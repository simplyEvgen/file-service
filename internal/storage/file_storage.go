package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type FileStorage struct {
	basePath string
	mu       sync.RWMutex
}

func NewFileStorage(basePath string) (*FileStorage, error) {
	if err := os.MkdirAll(basePath, 0755); err != nil {
		return nil, fmt.Errorf("не удалось создать директорию: %v", err)
	}
	return &FileStorage{basePath: basePath}, nil
}

func (fs *FileStorage) SaveFile(filename string, content []byte) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	filePath := filepath.Join(fs.basePath, filename)

	file, err := os.Create(filePath)
	if err != nil {
		return fmt.Errorf("не удалось создать файл: %v", err)
	}
	defer file.Close()

	if _, err := file.Write(content); err != nil {
		return fmt.Errorf("не удалось записать файл: %v", err)
	}

	return nil
}

func (fs *FileStorage) GetFile(filename string) ([]byte, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	filePath := filepath.Join(fs.basePath, filename)

	content, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("не удалось прочитать файл: %v", err)
	}

	return content, nil
}

func (fs *FileStorage) ListFiles() ([]FileInfo, error) {
	fs.mu.RLock()
	defer fs.mu.RUnlock()

	files, err := os.ReadDir(fs.basePath)
	if err != nil {
		return nil, fmt.Errorf("не удалось прочитать директорию: %v", err)
	}

	var fileInfos []FileInfo
	for _, file := range files {
		if !file.IsDir() {
			info, err := file.Info()
			if err != nil {
				continue
			}

			fileInfos = append(fileInfos, FileInfo{
				Filename:  file.Name(),
				CreatedAt: info.ModTime().Format(time.RFC3339),
				UpdatedAt: info.ModTime().Format(time.RFC3339),
			})
		}
	}

	return fileInfos, nil
}

type FileInfo struct {
	Filename  string
	CreatedAt string
	UpdatedAt string
}
