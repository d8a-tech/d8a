package protosessions_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/d8a-tech/d8a/pkg/bolt"
	"github.com/d8a-tech/d8a/pkg/encoding"
	"github.com/d8a-tech/d8a/pkg/hits"
	"github.com/d8a-tech/d8a/pkg/properties"
	"github.com/d8a-tech/d8a/pkg/protosessions"
	"github.com/d8a-tech/d8a/pkg/receiver"
	"github.com/d8a-tech/d8a/pkg/storage"
	bbolt "go.etcd.io/bbolt"
)

func benchHit(clientID, id string) *hits.Hit {
	h := hitAt(clientID, id, 0)
	userID := "user-" + clientID
	h.UserID = &userID // sessions are joined by stamp and user ID, so both are looked up
	h.Request.Headers.Set("User-Agent", "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko)")
	return h
}

// BenchmarkOrdinaryBatchesWhileAnnotationsWait measures processing ordinary hits while annotations
// of unrelated clients wait for proto-sessions that don't open. Bolt doesn't sync to disk here, so
// that the difference isn't lost in the time that takes.
func BenchmarkOrdinaryBatchesWhileAnnotationsWait(b *testing.B) {
	encoders := []struct {
		name   string
		encode encoding.EncoderFunc
		decode encoding.DecoderFunc
	}{
		{"cbor", encoding.CBOREncoder, encoding.CBORDecoder},
		{"gzipjson", encoding.GzipJSONEncoder, encoding.GzipJSONDecoder},
	}
	waiting := []struct{ count, bodyBytes int }{{0, 0}, {10, 1024}, {100, 1024}, {1024, 1024}, {960, 16 * 1024}}
	for _, encoder := range encoders {
		for _, w := range waiting {
			for _, batchSize := range []int{1, 100} {
				name := fmt.Sprintf("%s/waiting=%dx%dB/hits=%d", encoder.name, w.count, w.bodyBytes, batchSize)
				b.Run(name, func(b *testing.B) {
					benchmarkOrdinaryBatches(b, encoder.encode, encoder.decode, w.count, w.bodyBytes, batchSize)
				})
			}
		}
	}
}

func benchmarkOrdinaryBatches(
	b *testing.B,
	encode encoding.EncoderFunc,
	decode encoding.DecoderFunc,
	waiting, bodyBytes, batchSize int,
) {
	db, err := bbolt.Open(filepath.Join(b.TempDir(), "bolt.db"), 0o600, &bbolt.Options{NoSync: true})
	if err != nil {
		b.Fatal(err)
	}
	backend, err := bolt.NewBatchedProtosessionsIOBackend(db, encode, decode)
	if err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	orchestrator := protosessions.NewOrchestrator(
		ctx,
		protosessions.NewDeduplicatingBatchedIOBackend(backend),
		protosessions.NewGenericKVTimingWheelBackend("protosessions", storage.NewInMemoryKV()),
		protosessions.NewTestCloser(),
		receiver.NewTestStorage(func([]*hits.Hit) error { return nil }),
		properties.NewTestSettingRegistry(),
	)
	defer func() {
		cancel()
		orchestrator.Wait()
		_ = db.Close()
	}()
	handler := protosessions.NewHandler(orchestrator)
	send := func(batch []*hits.Hit) {
		if err := handler(map[string]string{}, &hits.HitProcessingTask{Hits: batch}); err != nil {
			b.Fatal(err)
		}
	}

	// The same hits are stored again and again, so that the database keeps its size.
	batches := make([][]*hits.Hit, 20)
	for i := range batches {
		for j := range batchSize {
			id := fmt.Sprintf("%d-%d", i, j)
			batches[i] = append(batches[i], benchHit("client-"+id, "hit-"+id))
		}
		send(batches[i])
	}
	annotations, openers := make([]*hits.Hit, waiting), make([]*hits.Hit, waiting)
	for i := range waiting {
		client := fmt.Sprintf("early-%d", i)
		annotations[i], openers[i] = benchHit(client, "note-"+client), benchHit(client, "opener-"+client)
		annotations[i].Annotation = true
		annotations[i].Request.Body = make([]byte, bodyBytes)
	}
	if waiting > 0 {
		send(annotations)
	}

	b.ReportAllocs()
	n := 0
	for b.Loop() {
		send(batches[n%len(batches)])
		n++
	}
	b.ReportMetric(float64(n*batchSize)/b.Elapsed().Seconds(), "hits/s")

	// All annotations waited until the end: each joins its session when it opens.
	if waiting > 0 {
		counts := countingAnnotations(b)
		send(openers)
		if late := counts().late; late != int64(waiting) {
			b.Fatalf("%d of %d annotations were still waiting", late, waiting)
		}
	}
}
