package main

import (
	"log"
	"sync"
	"vyshmarket/internal/domain"
	"vyshmarket/internal/httpapi"
	"vyshmarket/internal/messaging"
	"vyshmarket/internal/payments"
)

func main() {
	ctx, cancel := httpapi.Context()
	defer cancel()
	repo, err := payments.Open(httpapi.Env("DB_PATH", "data/payments.db"))
	if err != nil {
		log.Fatal(err)
	}
	defer repo.DB.Close()
	worker := messaging.Worker{DB: repo.DB, URL: httpapi.Env("NATS_URL", "nats://localhost:4222"), Subject: domain.OrderCreated, Durable: "payments-v1", Handle: repo.Process}
	var group sync.WaitGroup
	group.Add(1)
	go func() { defer group.Done(); worker.Run(ctx) }()
	err = httpapi.Serve(ctx, httpapi.Env("ADDR", ":8086"), repo.Handler())
	cancel()
	group.Wait()
	if err != nil {
		log.Print(err)
	}
}
