package service

import (
	"context"
	pb "file-service/internal/proto"
	"log"
	"sync"
	"time"

	"file-service/internal/config"
	"file-service/internal/storage"

	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type FileService struct {
	pb.UnimplementedFileServiceServer
	storage         *storage.FileStorage
	config          *config.Config
	uploadSem       *semaphore.Weighted
	downloadSem     *semaphore.Weighted
	listSem         *semaphore.Weighted
	activeUploads   sync.Map
	activeDownloads sync.Map
}

func NewFileService(cfg *config.Config, storage *storage.FileStorage) *FileService {
	return &FileService{
		storage:     storage,
		config:      cfg,
		uploadSem:   semaphore.NewWeighted(int64(cfg.Limits.UploadDownload)),
		downloadSem: semaphore.NewWeighted(int64(cfg.Limits.UploadDownload)),
		listSem:     semaphore.NewWeighted(int64(cfg.Limits.ListFiles)),
	}
}

func (s *FileService) UploadFile(ctx context.Context, req *pb.UploadFileRequest) (*pb.UploadFileResponse, error) {
	if !s.uploadSem.TryAcquire(1) {
		return nil, status.Error(codes.ResourceExhausted, "Превышено количество одновременных загрузок")
	}
	defer s.uploadSem.Release(1)
	// Временно задерживаем выполнение для демонстрации блокировки
	time.Sleep(1000 * time.Nanosecond)
	if req.Filename == "" {
		return nil, status.Error(codes.InvalidArgument, "Имя файла не может быть пустым")
	}

	if len(req.Content) == 0 {
		return nil, status.Error(codes.InvalidArgument, "Содержимое файла не может быть пустым")
	}

	if err := s.storage.SaveFile(req.Filename, req.Content); err != nil {
		log.Printf("Ошибка при сохранении файла: %v", err)
		return nil, status.Error(codes.Internal, "Не удалось сохранить файл")
	}

	return &pb.UploadFileResponse{
		Id:      req.Filename,
		Message: "Файл успешно загружен",
	}, nil
}

func (s *FileService) DownloadFile(req *pb.DownloadFileRequest, stream pb.FileService_DownloadFileServer) error {
	if !s.downloadSem.TryAcquire(1) {
		return status.Error(codes.ResourceExhausted, "Превышено количество одновременных скачиваний")
	}
	defer s.downloadSem.Release(1)
	// Временно задерживаем выполнение для демонстрации блокировки
	time.Sleep(100 * time.Nanosecond)
	if req.Filename == "" {
		return status.Error(codes.InvalidArgument, "Имя файла не может быть пустым")
	}

	content, err := s.storage.GetFile(req.Filename)
	if err != nil {
		log.Printf("Ошибка при получении файла: %v", err)
		return status.Error(codes.NotFound, "Файл не найден")
	}

	// Отправка файла чанками по 1KB
	chunkSize := 1024
	for i := 0; i < len(content); i += chunkSize {
		end := i + chunkSize
		if end > len(content) {
			end = len(content)
		}

		if err := stream.Send(&pb.DownloadFileResponse{
			Chunk: content[i:end],
		}); err != nil {
			log.Printf("Ошибка при отправке чанка: %v", err)
			return status.Error(codes.Internal, "Ошибка при отправке файла")
		}
	}

	return nil
}

func (s *FileService) ListFiles(ctx context.Context, req *pb.ListFilesRequest) (*pb.ListFilesResponse, error) {
	if !s.listSem.TryAcquire(1) {
		return nil, status.Error(codes.ResourceExhausted, "Превышено количество одновременных запросов списка файлов")
	}
	defer s.listSem.Release(1)
	// Временно задерживаем выполнение для демонстрации блокировки
	time.Sleep(1000 * time.Nanosecond)

	files, err := s.storage.ListFiles()
	if err != nil {
		log.Printf("Ошибка при получении списка файлов: %v", err)
		return nil, status.Error(codes.Internal, "Не удалось получить список файлов")
	}

	var pbFiles []*pb.FileInfo
	for _, file := range files {
		pbFiles = append(pbFiles, &pb.FileInfo{
			Filename:  file.Filename,
			CreatedAt: file.CreatedAt,
			UpdatedAt: file.UpdatedAt,
		})
	}

	return &pb.ListFilesResponse{Files: pbFiles}, nil
}
