package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Результат обработки заказа для передачи через канал
type OrderResult struct {
	ID    int
	Err   error
	Price int
}

func main() {
	// 1. Создаем общий контекст для всей системы с таймаутом 10 секунд
	sysCtx, sysCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer sysCancel() // Обязательно освобождаем ресурсы

	const totalOrders = 5
	var wg sync.WaitGroup
	resultChan := make(chan OrderResult, totalOrders)

	fmt.Println("=== Система обработки заказов запущена ===")

	// 2. Запускаем обработку 5 заказов, каждый в своей горутине
	for i := 1; i <= totalOrders; i++ {
		wg.Add(1)
		go processOrder(sysCtx, i, &wg, resultChan)
	}

	// Горутина для закрытия канала после завершения всех рабочих горутин
	go func() {
		wg.Wait()
		close(resultChan)
	}()

	// 3. Читаем результаты обработки заказов из канала
	for res := range resultChan {
		if res.Err != nil {
			fmt.Printf("[Система] Заказ №%d не обработан: %v\n", res.ID, res.Err)
		} else {
			fmt.Printf("[Система] Успех! Заказ №%d выполнен. Сумма: %d руб.\n", res.ID, res.Price)
		}
	}

	// Проверяем, по какой причине завершилась система
	if sysCtx.Err() == context.DeadlineExceeded {
		fmt.Println("=== Система остановлена: превышен общий лимит времени (10 сек) ===")
	} else {
		fmt.Println("=== Все доступные операции завершены. Система успешно отключена ===")
	}
}

// Функция имитации обработки отдельного заказа
func processOrder(parentCtx context.Context, orderID int, wg *sync.WaitGroup, ch chan<- OrderResult) {
	defer wg.Done()

	// На каждый заказ создаем свой контекст с таймаутом 3 секунды,
	// который наследуется от родительского контекста всей системы (sysCtx)
	orderCtx, orderCancel := context.WithTimeout(parentCtx, 3*time.Second)
	defer orderCancel()

	fmt.Printf("[Заказ №%d] Начало обработки...\n", orderID)

	// Генерируем случайное время работы от 1 до 5 секунд,
	// чтобы часть заказов укладывалась в 3 секунды, а часть — вызывала таймаут
	simulatedTime := time.Duration(1+rand.Intn(5)) * time.Second

	// Канал для имитации завершения внутренней «тяжелой» работы
	doneWork := make(chan OrderResult, 1)

	go func() {
		// Имитируем долгую операцию (например, запрос к БД или стороннему API)
		time.Sleep(simulatedTime)
		doneWork <- OrderResult{
			ID:    orderID,
			Price: (orderID * 100) + rand.Intn(50),
		}
	}()

	// Основной селектор управления жизненным циклом горутины
	select {
	case <-orderCtx.Done():
		// Сюда мы попадаем, если:
		// 1. Истекли 3 секунды таймаута этого заказа (context.DeadlineExceeded).
		// 2. Истекли 10 секунд общего контекста системы (родительская отмена).
		err := orderCtx.Err()
		if err == context.DeadlineExceeded {
			fmt.Printf("[Заказ №%d] Х Отмена по таймауту (превышено 3 сек)\n", orderID)
		} else {
			fmt.Printf("[Заказ №%d] Х Отмена: прервано общей системой\n", orderID)
		}
		ch <- OrderResult{ID: orderID, Err: err}

	case res := <-doneWork:
		// Сюда попадаем, если работа завершилась быстрее таймаутов
		fmt.Printf("[Заказ №%d] ✓ Успешное завершение горутины\n", orderID)
		ch <- res
	}
}
