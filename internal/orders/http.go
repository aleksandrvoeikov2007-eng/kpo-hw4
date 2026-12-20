package orders

import (
	"net/http"
	"vyshmarket/internal/httpapi"
)

func (r *Repository) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", httpapi.Health(r.DB))
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, req *http.Request) {
		user, ok := httpapi.User(w, req)
		if !ok {
			return
		}
		key, ok := httpapi.Key(w, req)
		if !ok {
			return
		}
		var body struct {
			Amount      int64  `json:"amount"`
			Description string `json:"description"`
		}
		if !httpapi.Decode(w, req, &body) {
			return
		}
		order, created, err := r.Create(req.Context(), user, key, body.Amount, body.Description)
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		status := 200
		if created {
			status = 202
		}
		httpapi.JSON(w, status, order)
	})
	mux.HandleFunc("GET /orders", func(w http.ResponseWriter, req *http.Request) {
		user, ok := httpapi.User(w, req)
		if !ok {
			return
		}
		orders, err := r.List(req.Context(), user)
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		httpapi.JSON(w, 200, orders)
	})
	mux.HandleFunc("GET /orders/{id}", func(w http.ResponseWriter, req *http.Request) {
		user, ok := httpapi.User(w, req)
		if !ok {
			return
		}
		order, err := r.Get(req.Context(), user, req.PathValue("id"))
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		httpapi.JSON(w, 200, order)
	})
	return mux
}
