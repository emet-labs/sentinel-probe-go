package otlp_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/emet-labs/sentinel-probe-go/emission"
	modelv1 "github.com/emet-labs/sentinel-probe-go/gen/sentinel/model/v1"
	"github.com/emet-labs/sentinel-probe-go/otlp"
)

// run is one process lifetime: take the state, emit one Event, shut down.
func run(t *testing.T, path string, accept bool) (epoch uint64, predecessor *uint64, saved bool) {
	t.Helper()
	previous, err := otlp.TakeSealedEpoch(path)
	if err != nil {
		t.Fatal(err)
	}
	allocator, err := emission.NewSequenceAllocator(emission.SequenceOptions{PreviousEpoch: previous})
	if err != nil {
		t.Fatal(err)
	}
	heartbeat, err := otlp.NewCompletenessHeartbeat(otlp.HeartbeatConfig{
		Source: allocator,
		Manual: true,
		Send: func(context.Context, *modelv1.ProducerCompletenessSignal) error {
			if accept {
				return nil
			}
			return errors.New("refused")
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	slot, err := allocator.Allocate()
	if err != nil {
		t.Fatal(err)
	}
	allocator.MarkExported(slot)
	epoch = allocator.Declaration().Epoch
	reports := heartbeat.Shutdown(context.Background())
	saved, err = otlp.SaveSealedEpoch(path, allocator.Declaration(), reports)
	if err != nil {
		t.Fatal(err)
	}
	return epoch, previous, saved
}

func TestEpochStateCarriesAnAcceptedSealedEpochIntoTheNextRunOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")

	first, predecessor, saved := run(t, path, true)
	if predecessor != nil || !saved {
		t.Fatalf("first run: predecessor %v, saved %v", predecessor, saved)
	}
	// Sentinel refuses the next run's close: nothing is left to claim.
	second, predecessor, saved := run(t, path, false)
	if predecessor == nil || *predecessor != first || second <= first || saved {
		t.Fatalf("second run: epoch %d, predecessor %v, saved %v", second, predecessor, saved)
	}
	if _, predecessor, _ := run(t, path, true); predecessor != nil {
		t.Fatalf("third run claims %d", *predecessor)
	}
}

func TestEpochStateIsNotSavedWhileASlotIsUnexported(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	allocator, err := emission.NewSequenceAllocator(emission.SequenceOptions{})
	if err != nil {
		t.Fatal(err)
	}
	heartbeat, err := otlp.NewCompletenessHeartbeat(otlp.HeartbeatConfig{
		Source: allocator,
		Manual: true,
		Send:   func(context.Context, *modelv1.ProducerCompletenessSignal) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := allocator.Allocate(); err != nil {
		t.Fatal(err)
	}
	reports := heartbeat.Shutdown(context.Background())
	if saved, err := otlp.SaveSealedEpoch(path, allocator.Declaration(), reports); saved || err != nil {
		t.Fatalf("saved %v, err %v", saved, err)
	}
}

func TestEpochStateRefusesAnUnreadableFileAndRemovesIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	if err := os.WriteFile(path, []byte("0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if epoch, err := otlp.TakeSealedEpoch(path); epoch != nil || err == nil {
		t.Fatalf("epoch %v, err %v", epoch, err)
	}
	if epoch, err := otlp.TakeSealedEpoch(path); epoch != nil || err != nil {
		t.Fatalf("after removal: epoch %v, err %v", epoch, err)
	}
}
