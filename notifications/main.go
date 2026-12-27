// Package main is the platform notification Lambda: a small Go service that
// turns CloudWatch alarms, Airflow callbacks and daily ML reports into emails
// via SES.
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sesv2"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := LoadConfig(os.Getenv)
	if err != nil {
		logger.Error("config_error", "error", err.Error())
		os.Exit(1)
	}

	ctx := context.Background()
	awsCfg, err := loadAWSConfig(ctx, cfg.Region)
	if err != nil {
		logger.Error("aws_config_error", "error", err.Error())
		os.Exit(1)
	}

	handler := &Handler{
		cfg:    cfg,
		sender: NewSESSender(sesv2.NewFromConfig(awsCfg), cfg.Sender),
		store:  NewS3Store(s3.NewFromConfig(awsCfg), cfg.Bucket),
		logger: logger,
		now:    time.Now,
	}

	lambda.Start(handler.Handle)
}
