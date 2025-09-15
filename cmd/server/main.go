package main

import (
	"context"
	pb "file-service/internal/proto"
	"fmt"
	"log"
	"net"

	"file-service/internal/config"
	"file-service/internal/service"
	"file-service/internal/storage"

	"google.golang.org/grpc"
)

func main() {
	// Загрузка конфигурации
	cfg, err := config.LoadConfig("config.yaml")
	if err != nil {
		log.Fatalf("Ошибка загрузки конфигурации: %v", err)
	}

	// Инициализация хранилища
	fileStorage, err := storage.NewFileStorage(cfg.Storage.Path)
	if err != nil {
		log.Fatalf("Ошибка инициализации хранилища: %v", err)
	}

	// Создание gRPC сервера
	grpcServer := grpc.NewServer(
		grpc.UnaryInterceptor(loggingUnaryInterceptor),
		grpc.StreamInterceptor(loggingStreamInterceptor),
	)

	// Регистрация сервиса
	fileService := service.NewFileService(cfg, fileStorage)
	pb.RegisterFileServiceServer(grpcServer, fileService)

	// Запуск сервера
	lis, err := net.Listen("tcp", fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port))
	if err != nil {
		log.Fatalf("Ошибка создания listener: %v", err)
	}

	log.Printf("Сервер запущен на %s:%d", cfg.Server.Host, cfg.Server.Port)
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Ошибка запуска сервера: %v", err)
	}
}

func loggingUnaryInterceptor(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
	log.Printf("Вызов метода: %s", info.FullMethod)
	return handler(ctx, req)
}

func loggingStreamInterceptor(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	log.Printf("Вызов stream метода: %s", info.FullMethod)
	return handler(srv, ss)
}
