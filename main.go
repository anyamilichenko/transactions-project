package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"sync"
	"time"

	_ "github.com/lib/pq"
)

const (
	dsn = "postgres://demo:demo123@localhost:5432/bank?sslmode=disable"
)

type BankService struct {
	db *sql.DB
}

func NewBankService(dsn string) (*BankService, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}

	if err := db.Ping(); err != nil {
		return nil, err
	}

	return &BankService{db: db}, nil
}

func (s *BankService) Close() {
	s.db.Close()
}

func (s *BankService) TransferWithIsolation(
	ctx context.Context,
	fromID, toID int,
	amount float64,
	isolationLevel sql.IsolationLevel,
) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: isolationLevel,
		ReadOnly:  false,
	})
	if err != nil {
		return fmt.Errorf("ошибка начала транзакции: %v", err)
	}
	defer tx.Rollback()

	var currentBalance float64
	err = tx.QueryRowContext(ctx,
		"SELECT balance FROM accounts WHERE id = $1 FOR UPDATE",
		fromID,
	).Scan(&currentBalance)
	if err != nil {
		return fmt.Errorf("ошибка получения баланса: %v", err)
	}

	if currentBalance < amount {
		return fmt.Errorf("недостаточно средств: %.2f < %.2f", currentBalance, amount)
	}

	_, err = tx.ExecContext(ctx,
		"UPDATE accounts SET balance = balance - $1 WHERE id = $2",
		amount, fromID,
	)
	if err != nil {
		return fmt.Errorf("ошибка списания: %v", err)
	}

	_, err = tx.ExecContext(ctx,
		"UPDATE accounts SET balance = balance + $1 WHERE id = $2",
		amount, toID,
	)
	if err != nil {
		return fmt.Errorf("ошибка зачисления: %v", err)
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO transactions (from_account_id, to_account_id, amount, type, status) 
		 VALUES ($1, $2, $3, 'transfer', 'completed')`,
		fromID, toID, amount,
	)
	if err != nil {
		return fmt.Errorf("ошибка записи транзакции: %v", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("ошибка коммита: %v", err)
	}

	log.Printf("Перевод %.2f с %d на %d успешен (уровень изоляции: %v)",
		amount, fromID, toID, isolationLevel)
	return nil
}

// Грязное чтение
func (s *BankService) ReadUncommittedDemo() {
	fmt.Println("\nДемонстрация 'Грязного чтения' (Read Uncommitted)")

	var wg sync.WaitGroup
	wg.Add(2)

	// В транзакции 1 изменяем данные, но не коммитим
	go func() {
		defer wg.Done()
		ctx := context.Background()
		tx, _ := s.db.BeginTx(ctx, &sql.TxOptions{
			Isolation: sql.LevelReadUncommitted,
		})

		//Изменяем баланс
		_, err := tx.Exec("UPDATE accounts SET balance = 9999 WHERE id = 1")
		if err != nil {
			log.Printf("Транзакция 1 (обновление): %v", err)
		}

		// Ждем, пока транзакция 2 прочитает незакоммиченные данные
		time.Sleep(2 * time.Second)
		tx.Rollback()
		log.Println("Транзакция 1 откачена")
	}()

	// Транзакция 2 читает незакоммиченные данные
	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Second)

		ctx := context.Background()
		tx, _ := s.db.BeginTx(ctx, &sql.TxOptions{
			Isolation: sql.LevelReadUncommitted,
		})

		var balance float64
		err := tx.QueryRow("SELECT balance FROM accounts WHERE id = 1").Scan(&balance)
		if err != nil {
			log.Printf("Транзакция 2 (чтение): %v", err)
		} else {
			log.Printf("Транзакция 2 прочитала незакоммиченный баланс: %.2f", balance)
		}
		tx.Commit()
	}()

	wg.Wait()
}

// Неповторяющееся чтение
func (s *BankService) NonRepeatableReadDemo() {
	fmt.Println("\nДемонстрация 'Неповторяющегося чтения'")

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		ctx := context.Background()
		tx, _ := s.db.BeginTx(ctx, &sql.TxOptions{
			Isolation: sql.LevelReadCommitted,
		})

		// Первое чтение
		var balance1 float64
		tx.QueryRow("SELECT balance FROM accounts WHERE id = 2").Scan(&balance1)
		log.Printf("Транзакция 1: первое чтение баланса = %.2f", balance1)

		time.Sleep(2 * time.Second)

		// Второе чтение (тут может получить другое значение)
		var balance2 float64
		tx.QueryRow("SELECT balance FROM accounts WHERE id = 2").Scan(&balance2)
		log.Printf("Транзакция 1: второе чтение баланса = %.2f", balance2)

		if balance1 != balance2 {
			log.Println("Обнаружено неповторяющееся чтение")
		}

		tx.Commit()
	}()

	go func() {
		defer wg.Done()
		time.Sleep(1 * time.Second)

		ctx := context.Background()
		tx, _ := s.db.BeginTx(ctx, nil)

		// Изменяем баланс между чтениями первой транзакции
		_, err := tx.Exec("UPDATE accounts SET balance = balance + 100 WHERE id = 2")
		if err != nil {
			log.Printf("Транзакция 2: %v", err)
		}
		tx.Commit()
		log.Println("Транзакция 2 обновила баланс")
	}()

	wg.Wait()
}

// Проблема Потерянного обновления
func (s *BankService) LostUpdateDemo() {
	fmt.Println("\nДемонстрация 'Потерянного обновления'")

	s.db.Exec("UPDATE accounts SET balance = 1000 WHERE id = 3")

	var wg sync.WaitGroup
	wg.Add(2)

	// Тут обе транзакции пытаются увеличить баланс
	for i := 0; i < 2; i++ {
		go func(workerID int) {
			defer wg.Done()
			ctx := context.Background()

			tx, _ := s.db.BeginTx(ctx, &sql.TxOptions{
				Isolation: sql.LevelReadCommitted,
			})

			var balance float64
			tx.QueryRow("SELECT balance FROM accounts WHERE id = 3").Scan(&balance)

			time.Sleep(500 * time.Millisecond)

			newBalance := balance + 50
			_, err := tx.Exec("UPDATE accounts SET balance = $1 WHERE id = 3", newBalance)
			if err != nil {
				log.Printf("Рабочий %d: %v", workerID, err)
			}

			tx.Commit()
			log.Printf("Рабочий %d обновил баланс на %.2f", workerID, newBalance)
		}(i + 1)
	}

	wg.Wait()

	var finalBalance float64
	s.db.QueryRow("SELECT balance FROM accounts WHERE id = 3").Scan(&finalBalance)
	log.Printf("Финальный баланс: %.2f (ожидалось: 1100.00)", finalBalance)
}

// Serializable изоляция
func (s *BankService) TransferWithSerializable() {

	s.db.Exec("UPDATE accounts SET balance = 1000 WHERE id = 1")
	s.db.Exec("UPDATE accounts SET balance = 1000 WHERE id = 2")

	var wg sync.WaitGroup
	wg.Add(2)

	for i := 0; i < 2; i++ {
		go func(workerID int) {
			defer wg.Done()
			ctx := context.Background()

			maxRetries := 3
			for retry := 0; retry < maxRetries; retry++ {
				err := s.TransferWithIsolation(ctx, 1, 2, 200, sql.LevelSerializable)
				if err != nil {
					if err.Error() == "sql: transaction has already been committed or rolled back" {
						log.Printf("Рабочий %d: попытка %d - сериализационная ошибка, повтор...",
							workerID, retry+1)
						time.Sleep(time.Duration(retry) * 100 * time.Millisecond)
						continue
					}
					log.Printf("Рабочий %d: ошибка: %v", workerID, err)
					break
				}
				log.Printf("Рабочий %d: перевод успешен", workerID)
				break
			}
		}(i + 1)
	}

	wg.Wait()

	var balance1, balance2 float64
	s.db.QueryRow("SELECT balance FROM accounts WHERE id = 1").Scan(&balance1)
	s.db.QueryRow("SELECT balance FROM accounts WHERE id = 2").Scan(&balance2)
	log.Printf("Финальные балансы: Аккаунт 1 = %.2f, Аккаунт 2 = %.2f", balance1, balance2)
}

func (s *BankService) ShowBalances() {
	fmt.Println("\nТекущие балансы")

	rows, err := s.db.Query(`
		SELECT id, name, balance 
		FROM accounts 
		ORDER BY id
	`)
	if err != nil {
		log.Fatal(err)
	}
	defer rows.Close()

	for rows.Next() {
		var id int
		var name string
		var balance float64

		if err := rows.Scan(&id, &name, &balance); err != nil {
			log.Fatal(err)
		}

		fmt.Printf("Аккаунт %d (%s): %.2f\n", id, name, balance)
	}
}

func main() {
	bank, err := NewBankService(dsn)
	if err != nil {
		log.Fatal("Ошибка подключения к БД:", err)
	}
	defer bank.Close()

	bank.ShowBalances()

	bank.ReadUncommittedDemo()
	bank.NonRepeatableReadDemo()
	bank.LostUpdateDemo()
	bank.TransferWithSerializable()

	bank.ShowBalances()

	ctx := context.Background()

	bank.db.Exec("UPDATE accounts SET balance = 500 WHERE id = 1")
	bank.db.Exec("UPDATE accounts SET balance = 500 WHERE id = 2")

	//Read Committed
	err = bank.TransferWithIsolation(ctx, 1, 2, 100, sql.LevelReadCommitted)
	if err != nil {
		log.Printf("Read Committed перевод: %v", err)
	}

	//Repeatable Read
	err = bank.TransferWithIsolation(ctx, 1, 2, 50, sql.LevelRepeatableRead)
	if err != nil {
		log.Printf("Repeatable Read перевод: %v", err)
	}

	bank.ShowBalances()
}
