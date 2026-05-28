package queue

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestProducer_Publish(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	p := NewProducer(rdb, "image:queue")

	id, err := p.Publish(context.Background(), "img_abc")
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if id == "" {
		t.Fatal("empty id")
	}

	res, err := rdb.XRange(context.Background(), "image:queue", "-", "+").Result()
	if err != nil {
		t.Fatalf("xrange: %v", err)
	}
	if len(res) != 1 || res[0].Values["task_id"] != "img_abc" {
		t.Fatalf("unexpected: %+v", res)
	}
}
