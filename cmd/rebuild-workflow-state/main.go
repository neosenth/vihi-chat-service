package main

import (
	"context"
	"flag"
	"log"

	"git.xsenth.com/neosenth/vihi-chat-service/internal/client"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/config"
	"git.xsenth.com/neosenth/vihi-chat-service/internal/repository"
)

func main() {
	rebuildDeliveries := flag.Bool("deliveries", true, "backfill message_deliveries from message_reads")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	userClient := client.NewUserClient(client.UserClientConfig{
		BaseURL:     cfg.UserService.URL,
		Timeout:     cfg.UserService.Timeout,
		ServiceName: cfg.Service.ServiceName,
	})
	repo := repository.New(cfg, userClient)
	defer repo.Close()

	ctx := context.Background()
	if *rebuildDeliveries {
		count, err := repo.BackfillMessageDeliveriesFromReads(ctx)
		if err != nil {
			log.Fatalf("backfill deliveries: %v", err)
		}
		log.Printf("backfilled message deliveries: %d", count)
	}
}
