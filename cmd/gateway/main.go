package main

import (
	"log"
	"vyshmarket/internal/gateway"
	"vyshmarket/internal/httpapi"
)

func main() {
	ctx, cancel := httpapi.Context()
	defer cancel()
	handler, err := gateway.Handler(httpapi.Env("ORDERS_URL", "http://localhost:8085"), httpapi.Env("PAYMENTS_URL", "http://localhost:8086"))
	if err != nil {
		log.Fatal(err)
	}
	if err = httpapi.Serve(ctx, httpapi.Env("ADDR", ":8084"), handler); err != nil {
		log.Print(err)
	}
}
