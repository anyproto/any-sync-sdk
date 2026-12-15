package anysyncx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"

	"github.com/anyproto/any-sync/app"
	"github.com/anyproto/any-sync/app/logger"
	"github.com/anyproto/any-sync/auth/authclient"
	"go.uber.org/zap"
)

const receiptsDirName = "receipts"

var receiptLog = logger.NewNamed("anysyncx.receiptstore")

type storedReceipt struct {
	Receipt  []byte `json:"receipt,omitempty"`
	Enforced bool   `json:"enforced"`
}

// receiptStore persists device-local sync receipts per (networkId, account)
// under <DataDir>/receipts/.
type receiptStore struct {
	dir string
	mu  sync.Mutex
}

func newReceiptStore(dir string) *receiptStore {
	return &receiptStore{dir: dir}
}

func (s *receiptStore) Init(*app.App) error { return nil }

func (s *receiptStore) Name() string { return authclient.CNameStore }

func (s *receiptStore) LoadReceipt(_ context.Context, networkId, account string) (saved authclient.Saved, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.path(networkId, account)
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		return authclient.Saved{}, nil
	}
	if err != nil {
		return authclient.Saved{}, err
	}
	var st storedReceipt
	if err = json.Unmarshal(raw, &st); err != nil {
		receiptLog.Warn("corrupt saved sync receipt; ignoring", zap.String("path", p), zap.Error(err))
		return authclient.Saved{}, nil
	}
	return authclient.Saved{Receipt: st.Receipt, Enforced: st.Enforced}, nil
}

func (s *receiptStore) SaveReceipt(_ context.Context, networkId, account string, saved authclient.Saved) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := json.Marshal(storedReceipt{Receipt: saved.Receipt, Enforced: saved.Enforced})
	if err != nil {
		return err
	}
	if err = os.MkdirAll(s.dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(s.dir, "receipt-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	if err = f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err = f.Write(raw); err != nil {
		_ = f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, s.path(networkId, account)); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func (s *receiptStore) path(networkId, account string) string {
	sum := sha256.Sum256([]byte(networkId + "\x00" + account))
	return filepath.Join(s.dir, hex.EncodeToString(sum[:])+".json")
}
