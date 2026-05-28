package apperr

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestErrorEnvelope_JSONShape(t *testing.T) {
	e := New(http.StatusBadRequest, "invalid_request_error", "invalid_size", "size must be one of 1024x1024", "size")
	body, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	got := string(body)
	want := `{"error":{"code":"invalid_size","message":"size must be one of 1024x1024","type":"invalid_request_error","param":"size"}}`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if e.HTTPStatus() != http.StatusBadRequest {
		t.Errorf("HTTPStatus = %d", e.HTTPStatus())
	}
}

func TestErrorEnvelope_NilParam(t *testing.T) {
	e := New(http.StatusInternalServerError, "server_error", "internal_error", "boom", "")
	body, _ := json.Marshal(e)
	got := string(body)
	want := `{"error":{"code":"internal_error","message":"boom","type":"server_error","param":null}}`
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
