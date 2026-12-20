package payments

import (
	"net/http"
	"vyshmarket/internal/httpapi"
)

func (r *Repository) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", httpapi.Health(r.DB))
	mux.HandleFunc("POST /accounts", func(w http.ResponseWriter, req *http.Request) {
		user, ok := httpapi.User(w, req)
		if !ok {
			return
		}
		account, err := r.Create(req.Context(), user)
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		httpapi.JSON(w, 201, account)
	})
	mux.HandleFunc("GET /accounts/balance", func(w http.ResponseWriter, req *http.Request) {
		user, ok := httpapi.User(w, req)
		if !ok {
			return
		}
		account, err := r.Balance(req.Context(), user)
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		httpapi.JSON(w, 200, account)
	})
	mux.HandleFunc("POST /accounts/topups", func(w http.ResponseWriter, req *http.Request) {
		user, ok := httpapi.User(w, req)
		if !ok {
			return
		}
		key, ok := httpapi.Key(w, req)
		if !ok {
			return
		}
		var body struct {
			Amount int64 `json:"amount"`
		}
		if !httpapi.Decode(w, req, &body) {
			return
		}
		account, err := r.TopUp(req.Context(), user, key, body.Amount)
		if err != nil {
			httpapi.Error(w, err)
			return
		}
		httpapi.JSON(w, 200, account)
	})
	return mux
}
