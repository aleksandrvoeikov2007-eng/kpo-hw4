package gateway

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"vyshmarket/internal/httpapi"
)

func proxy(address string) (http.Handler, error) {
	target, err := url.Parse(address)
	if err != nil {
		return nil, err
	}
	if (target.Scheme != "http" && target.Scheme != "https") || target.Host == "" {
		return nil, errors.New("некорректный адрес сервиса")
	}
	p := httputil.NewSingleHostReverseProxy(target)
	p.Transport = &http.Transport{DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, ResponseHeaderTimeout: 5 * time.Second, IdleConnTimeout: 60 * time.Second, MaxIdleConnsPerHost: 32}
	p.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		status := 503
		code := "service_unavailable"
		var timeout net.Error
		if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout()) {
			status = 504
			code = "service_timeout"
		}
		httpapi.Fail(w, status, code, "Сервис временно недоступен. Повторите запрос с тем же Idempotency-Key")
	}
	return p, nil
}

func Handler(ordersURL, paymentsURL string) (http.Handler, error) {
	orders, err := proxy(ordersURL)
	if err != nil {
		return nil, err
	}
	payments, err := proxy(paymentsURL)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/orders", orders)
	mux.Handle("/orders/", orders)
	mux.Handle("/accounts", payments)
	mux.Handle("/accounts/", payments)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { httpapi.JSON(w, 200, map[string]string{"status": "ok"}) })
	return mux, nil
}
