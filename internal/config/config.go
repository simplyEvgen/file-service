package config

import (
	"gopkg.in/yaml.v2"
	"os"
)

type Config struct {
	Server struct {
		Host string `yaml:"host"`
		Port int    `yaml:"port"`
	} `yaml:"server"`

	Storage struct {
		Path string `yaml:"path"`
	} `yaml:"storage"`

	Limits struct {
		UploadDownload int `yaml:"upload_download"`
		ListFiles      int `yaml:"list_files"`
	} `yaml:"limits"`
}

func LoadConfig(path string) (*Config, error) {
	config := &Config{}

	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	d := yaml.NewDecoder(file)
	if err := d.Decode(config); err != nil {
		return nil, err
	}

	// Установка значений по умолчанию
	if config.Server.Host == "" {
		config.Server.Host = "localhost"
	}
	if config.Server.Port == 0 {
		config.Server.Port = 50051
	}
	if config.Storage.Path == "" {
		config.Storage.Path = "./uploads"
	}
	if config.Limits.UploadDownload == 0 {
		config.Limits.UploadDownload = 10
	}
	if config.Limits.ListFiles == 0 {
		config.Limits.ListFiles = 100
	}

	return config, nil
}
