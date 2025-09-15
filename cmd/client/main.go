package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"file-service/internal/config"
	"file-service/internal/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type TestClient struct {
	client pb.FileServiceClient
	conn   *grpc.ClientConn
	config *config.Config
}

func NewTestClient(cfg *config.Config) (*TestClient, error) {
	address := fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port)

	conn, err := grpc.Dial(address, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("не удалось подключиться к серверу: %v", err)
	}

	client := pb.NewFileServiceClient(conn)

	return &TestClient{
		client: client,
		conn:   conn,
		config: cfg,
	}, nil
}

func (tc *TestClient) Close() {
	tc.conn.Close()
}

func (tc *TestClient) TestUploadFile(filename string, content []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := tc.client.UploadFile(ctx, &pb.UploadFileRequest{
		Filename: filename,
		Content:  content,
	})

	return err
}

func (tc *TestClient) TestDownloadFile(filename string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := tc.client.DownloadFile(ctx, &pb.DownloadFileRequest{
		Filename: filename,
	})
	if err != nil {
		return err
	}

	// Читаем все чанки чтобы завершить скачивание
	for {
		_, errS := stream.Recv()
		if errS != nil {
			if errS == io.EOF {
				return nil
			}
			return errS
		}
	}

}

func (tc *TestClient) TestListFiles() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := tc.client.ListFiles(ctx, &pb.ListFilesRequest{})
	return err
}

func (tc *TestClient) RunAllTests() {
	fmt.Println("🚀 Запуск тестов сервиса файлов...")
	fmt.Println()

	// Тест 1: Одиночная загрузка файла
	fmt.Println("1. Тест одиночной загрузки файла:")
	if err := tc.testSingleUpload(); err != nil {
		log.Printf("❌ Ошибка: %v", err)
	} else {
		fmt.Println("✅ Успешно")
	}
	fmt.Println()

	// Тест 2: Одиночное скачивание файла
	fmt.Println("2. Тест одиночного скачивания файла:")
	if err := tc.testSingleDownload(); err != nil {
		log.Printf("❌ Ошибка: %v", err)
	} else {
		fmt.Println("✅ Успешно")
	}
	fmt.Println()

	// Тест 3: Получение списка файлов
	fmt.Println("3. Тест получения списка файлов:")
	if err := tc.testListFiles(); err != nil {
		log.Printf("❌ Ошибка: %v", err)
	} else {
		fmt.Println("✅ Успешно")
	}
	fmt.Println()

	// Тест 4: Лимит одновременных загрузок
	fmt.Println("4. Тест лимита одновременных загрузок:")
	tc.testConcurrentUploadLimit()
	fmt.Println()

	// Тест 5: Лимит одновременных скачиваний
	fmt.Println("5. Тест лимита одновременных скачиваний:")
	tc.testConcurrentDownloadLimit()
	fmt.Println()

	// Тест 6: Лимит одновременных запросов списка
	fmt.Println("6. Тест лимита одновременных запросов списка:")
	tc.testConcurrentListLimit()
	fmt.Println()

	fmt.Println("🎉 Все тесты завершены!")
}

func (tc *TestClient) testSingleUpload() error {
	content := []byte("test content for single upload")
	return tc.TestUploadFile("test_single.txt", content)
}

func (tc *TestClient) testSingleDownload() error {
	return tc.TestDownloadFile("test_single.txt")
}

func (tc *TestClient) testListFiles() error {
	return tc.TestListFiles()
}

func (tc *TestClient) testConcurrentUploadLimit() {
	var wg sync.WaitGroup
	ConcurrentUploadLimit := tc.config.Limits.UploadDownload * 10
	results := make(chan error, ConcurrentUploadLimit)

	fmt.Printf("   Запуск %d одновременных загрузок (лимит: %d)...\n",
		ConcurrentUploadLimit, tc.config.Limits.UploadDownload)

	for i := 0; i < ConcurrentUploadLimit; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()

			filename := fmt.Sprintf("concurrent_test_%d.txt", index)
			content := []byte(fmt.Sprintf("content for file %d", index))

			err := tc.TestUploadFile(filename, content)
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)

	successCount := 0
	limitExceededCount := 0
	otherErrors := 0

	for err := range results {
		if err == nil {
			successCount++
		} else if status.Code(err) == codes.ResourceExhausted {
			limitExceededCount++
		} else {
			otherErrors++
		}
	}

	fmt.Printf("   Результаты:\n")
	fmt.Printf("   - Успешных: %d\n", successCount)
	fmt.Printf("   - Превышение лимита: %d\n", limitExceededCount)
	fmt.Printf("   - Другие ошибки: %d\n", otherErrors)

	if limitExceededCount > 0 {
		fmt.Println("   ✅ Лимит одновременных загрузок работает корректно")
	} else {
		fmt.Println("   ❌ Лимит одновременных загрузок не работает как ожидалось")
	}
}

func (tc *TestClient) testConcurrentDownloadLimit() {
	var wg sync.WaitGroup
	ConcurrentUploadLimit := tc.config.Limits.UploadDownload * 10
	results := make(chan error, ConcurrentUploadLimit)

	fmt.Printf("   Запуск %d одновременных скачиваний (лимит: %d)...\n",
		ConcurrentUploadLimit, tc.config.Limits.UploadDownload)

	for i := 0; i < ConcurrentUploadLimit; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()

			filename := fmt.Sprintf("concurrent_test_%d.txt", index%5) // Используем существующие файлы
			err := tc.TestDownloadFile(filename)
			results <- err
		}(i)
	}
	wg.Wait()
	close(results)

	successCount := 0
	limitExceededCount := 0
	otherErrors := 0

	for err := range results {
		if err == nil {
			successCount++
		} else if status.Code(err) == codes.ResourceExhausted {
			limitExceededCount++
		} else {
			otherErrors++
		}
	}

	fmt.Printf("   Результаты:\n")
	fmt.Printf("   - Успешных: %d\n", successCount)
	fmt.Printf("   - Превышение лимита: %d\n", limitExceededCount)
	fmt.Printf("   - Другие ошибки: %d\n", otherErrors)

	if limitExceededCount > 0 {
		fmt.Println("   ✅ Лимит одновременных скачиваний работает корректно")
	} else {
		fmt.Println("   ❌ Лимит одновременных скачиваний не работает как ожидалось")
	}
}

func (tc *TestClient) testConcurrentListLimit() {
	var wg sync.WaitGroup
	ConcurrentListLimit := tc.config.Limits.ListFiles * 10
	results := make(chan error, ConcurrentListLimit)

	fmt.Printf("   Запуск %d одновременных запросов списка (лимит: %d)...\n",
		ConcurrentListLimit, tc.config.Limits.ListFiles)

	for i := 0; i < ConcurrentListLimit; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			err := tc.TestListFiles()
			results <- err
		}(i)
	}

	wg.Wait()
	close(results)

	successCount := 0
	limitExceededCount := 0
	otherErrors := 0

	for err := range results {
		if err == nil {
			successCount++
		} else if status.Code(err) == codes.ResourceExhausted {
			limitExceededCount++
		} else {
			otherErrors++
		}
	}

	fmt.Printf("   Результаты:\n")
	fmt.Printf("   - Успешных: %d\n", successCount)
	fmt.Printf("   - Превышение лимита: %d\n", limitExceededCount)
	fmt.Printf("   - Другие ошибки: %d\n", otherErrors)

	if limitExceededCount > 0 {
		fmt.Println("   ✅ Лимит одновременных запросов списка работает корректно")
	} else {
		fmt.Println("   ❌ Лимит одновременных запросов списка не работает как ожидалось")
	}
}

func main() {
	// Загрузка конфигурации
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatalf("Ошибка загрузки конфигурации: %v", err)
	}

	// Создание клиента
	client, err := NewTestClient(cfg)
	if err != nil {
		log.Fatalf("Ошибка создания клиента: %v", err)
	}
	defer client.Close()

	// Проверка доступности сервера
	fmt.Println("Проверка подключения к серверу...")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err = client.client.ListFiles(ctx, &pb.ListFilesRequest{})
	if err != nil && status.Code(err) != codes.Unavailable {
		log.Fatalf("Сервер недоступен: %v", err)
	}

	fmt.Println("✅ Подключение к серверу установлено")
	fmt.Println()

	// Запуск всех тестов
	client.RunAllTests()
}
