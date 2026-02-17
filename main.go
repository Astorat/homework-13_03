package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// ----- Шаг 1: Структуры данных -----

// Job представляет задание на обработку URL.
type Job struct {
	ID  int
	URL string
}

// Result представляет результат обработки задания.
type Result struct {
	Job      Job
	Status   string
	Duration time.Duration
}

// ----- Шаг 2: Функция-воркер -----

// worker читает задания из канала jobs, имитирует HTTP-запрос
// и отправляет результат в канал results.
func worker(id int, jobs <-chan Job, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		start := time.Now()

		// Имитация HTTP-запроса: случайная задержка от 100 до 500 мс.
		delay := time.Duration(100+rand.Intn(401)) * time.Millisecond
		time.Sleep(delay)

		duration := time.Since(start)

		results <- Result{
			Job:      job,
			Status:   "обработан",
			Duration: duration,
		}

		fmt.Printf("  [Воркер %d] %s → %s (%v)\n", id, job.URL, "обработан", duration.Round(time.Millisecond))
	}
}

func main() {
	// Список URL-адресов для анализа.
	urls := []string{
		"https://example.com",
		"https://google.com",
		"https://github.com",
		"https://go.dev",
		"https://stackoverflow.com",
		"https://habr.com",
		"https://reddit.com",
		"https://wikipedia.org",
		"https://youtube.com",
		"https://cloudflare.com",
		"https://amazon.com",
		"https://twitter.com",
		"https://linkedin.com",
		"https://medium.com",
		"https://gitlab.com",
	}

	const numWorkers = 5 // Ограничение количества воркеров (Worker Pool).

	// ----- Шаг 3: Fan-out / Worker Pool -----

	jobs := make(chan Job, len(urls))       // Буферизованный канал заданий.
	results := make(chan Result, len(urls)) // Буферизованный канал результатов.

	var wg sync.WaitGroup

	fmt.Printf("Запуск анализа производительности: %d URL, %d воркеров\n", len(urls), numWorkers)
	fmt.Println("────────────────────────────────────────────────────────")

	// Запускаем пул воркеров (Fan-out).
	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	// ----- Шаг 5 (часть 1): Отправка заданий в канал -----

	for i, url := range urls {
		jobs <- Job{ID: i + 1, URL: url}
	}
	close(jobs) // Закрываем канал — воркеры узнают, что заданий больше нет.

	// ----- Шаг 4: Fan-in (сбор результатов) -----

	// Горутина ожидает завершения всех воркеров и закрывает канал результатов.
	go func() {
		wg.Wait()
		close(results)
	}()

	// ----- Шаг 5 (часть 2): Агрегация результатов -----

	var allResults []Result
	for res := range results {
		allResults = append(allResults, res)
	}

	// ----- Вывод итогового отчёта -----

	fmt.Println("────────────────────────────────────────────────────────")
	fmt.Println("ИТОГОВЫЙ ОТЧЁТ")
	fmt.Println("────────────────────────────────────────────────────────")
	fmt.Printf("%-4s  %-35s  %-12s  %s\n", "№", "URL", "Статус", "Время")
	fmt.Println("----  -----------------------------------  ------------  ----------")

	var totalDuration time.Duration
	successCount := 0

	for _, r := range allResults {
		fmt.Printf("%-4d  %-35s  %-12s  %v\n",
			r.Job.ID, r.Job.URL, r.Status, r.Duration.Round(time.Millisecond))
		totalDuration += r.Duration
		if r.Status == "обработан" {
			successCount++
		}
	}

	avgDuration := totalDuration / time.Duration(len(allResults))

	fmt.Println("────────────────────────────────────────────────────────")
	fmt.Printf("Всего URL:         %d\n", len(allResults))
	fmt.Printf("Успешно обработано: %d\n", successCount)
	fmt.Printf("Среднее время:     %v\n", avgDuration.Round(time.Millisecond))
	fmt.Printf("Суммарное время:   %v\n", totalDuration.Round(time.Millisecond))
	fmt.Println("────────────────────────────────────────────────────────")
}
