package main

import (
	"flag"
	"time"

	"github.com/akrylysov/pogreb"
	"github.com/tree-db/treedb-bench/kvstore"
)

var (
	pogrebNoSync = flag.Bool("pogreb-nosync", false, "Pogreb: use relaxed sync/background sync if possible")
)

func init() {
	RegisterPreparedDB("pogreb", preparePogrebOpen)
}

type PogrebWrapper struct {
	db *pogreb.DB
}

func preparePogrebOpen(dir string) (DBPreparedOpen, error) {
	noSync := *pogrebNoSync
	return func() (kvstore.DB, error) {
		return openPogrebWithOptions(dir, noSync)
	}, nil
}

func NewPogreb(dir string) (kvstore.DB, error) {
	return openPogrebWithOptions(dir, *pogrebNoSync)
}

func openPogrebWithOptions(dir string, noSync bool) (kvstore.DB, error) {
	realOpts := &pogreb.Options{}
	if noSync {
		realOpts.BackgroundSyncInterval = 1 * time.Second
	}

	db, err := pogreb.Open(dir, realOpts)
	if err != nil {
		return nil, err
	}
	return &PogrebWrapper{db: db}, nil
}

func (p *PogrebWrapper) Name() string { return "Pogreb" }
func (p *PogrebWrapper) Close() error { return p.db.Close() }

func (p *PogrebWrapper) Get(key []byte) ([]byte, error) {
	val, err := p.db.Get(key)
	if err != nil {
		return nil, err
	}
	return val, nil
}

func (p *PogrebWrapper) Set(key, value []byte) error {
	return p.db.Put(key, value)
}

func (p *PogrebWrapper) Delete(key []byte) error {
	return p.db.Delete(key)
}

func (p *PogrebWrapper) ForEach(fn func(k, v []byte) error) error {
	it := p.db.Items()
	for {
		k, v, err := it.Next()
		if err == pogreb.ErrIterationDone {
			break
		}
		if err != nil {
			return err
		}
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}
