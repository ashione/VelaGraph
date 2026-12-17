package native

import (
	"context"
	"errors"
	"sync"
)

// PreparedIDBatch reuses a fixed list of Gremlin plans for point lookups.
// Only the plans persist. Every read supplies its own store, IDs and options.
// Concurrent queries are safe. Copies share one owner. Call Close when done.
type PreparedIDBatch struct{ owner *idBatchOwner }

type idBatchOwner struct {
	mu    sync.RWMutex
	plans []*Prepared
}

// PrepareIDBatch prepares 1..MaxQueries texts with BindStartIDs enabled.
// Each query replaces the entire V or E start list with a single supplied ID.
// On failure all previously acquired plans are released.
func PrepareIDBatch(ctx context.Context, texts []string) (*PreparedIDBatch, error) {
	if len(texts) == 0 || len(texts) > MaxQueries {
		return nil, &Error{Code: CodeLimit, Message: "invalid prepared batch size"}
	}
	o := &idBatchOwner{plans: make([]*Prepared, 0, len(texts))}
	b := &PreparedIDBatch{owner: o}
	for _, text := range texts {
		p, err := Prepare(ctx, text, PrepareOptions{BindStartIDs: true})
		if err != nil {
			if cleanup := b.Close(); cleanup != nil {
				return nil, errors.Join(err, cleanup)
			}
			return nil, err
		}
		o.plans = append(o.plans, p)
	}
	return b, nil
}

// Query runs one Store.QueryView batch and returns owned results in ID order,
// then text order. Each (ID, text) gets its own result, even for duplicate IDs
// or zero rows. The product must be in 1..MaxQueries. Tighter limits still apply.
func (b *PreparedIDBatch) Query(ctx context.Context, store *Store, ids []uint64, opts QueryOptions) (BatchResult, error) {
	view, err := b.QueryView(ctx, store, ids, opts)
	if err != nil {
		return BatchResult{}, err
	}
	defer view.Close()
	return view.Materialize()
}

// QueryView uses the same ordering as Query and never splits a read across
// snapshots. The caller must close the returned view independently of the plans.
func (b *PreparedIDBatch) QueryView(ctx context.Context, store *Store, ids []uint64, opts QueryOptions) (*BatchView, error) {
	if b == nil || b.owner == nil {
		return nil, ErrClosed
	}
	o := b.owner
	o.mu.RLock()
	defer o.mu.RUnlock()
	if len(o.plans) == 0 {
		return nil, ErrClosed
	}
	if len(ids) == 0 || len(ids) > MaxQueries/len(o.plans) {
		return nil, &Error{Code: CodeLimit, Message: "invalid expanded query count"}
	}
	qs := make([]Query, 0, len(ids)*len(o.plans))
	for i := range ids {
		for _, p := range o.plans {
			qs = append(qs, p.Query(ids[i:i+1]))
		}
	}
	return store.QueryView(ctx, qs, opts)
}

// Close waits for in-flight native reads before releasing the plans.
// Repeated calls are safe. Closing any copy retires the entire batch.
func (b *PreparedIDBatch) Close() error {
	if b == nil || b.owner == nil {
		return nil
	}
	o := b.owner
	o.mu.Lock()
	defer o.mu.Unlock()
	var err error
	for _, p := range o.plans {
		err = errors.Join(err, p.Close())
	}
	o.plans = nil
	return err
}
