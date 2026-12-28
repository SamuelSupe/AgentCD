package client

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	v "agentcd/api/v1alpha1"
	"agentcd/internal/contract"
)

type JournalEntry struct {
	ID        string    `json:"requestId"`
	Cluster   string    `json:"cluster"`
	Server    string    `json:"server"`
	Identity  string    `json:"subjectFingerprint"`
	Digest    string    `json:"digest"`
	Operation string    `json:"operation"`
	Created   time.Time `json:"createdAt"`
}

func (c *Client) directory(who contract.Identity) string {
	return filepath.Join(c.cfg.StateDir, v.Hash(c.cfg.Server+"\x00"+who.Cluster+"\x00"+who.Subject))
}
func (c *Client) save(who contract.Identity, id, digest, operation string) error {
	dir := c.directory(who)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(dir, v.Hash(id+"."+digest)+".json")
	entry := JournalEntry{ID: id, Cluster: who.Cluster, Server: c.cfg.Server, Identity: v.Hash(who.Subject), Digest: digest, Operation: operation, Created: time.Now().UTC()}
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = json.NewEncoder(f).Encode(entry); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	parent, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer parent.Close()
	// Serialize replacement with rotation by another CLI or MCP process.
	if err = syscall.Flock(int(parent.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	if err = parent.Sync(); err != nil {
		return err
	}
	c.rotateJournal(who, dir, entry.Created)
	return nil
}

const journalTTL = 30 * 24 * time.Hour

type journalPage struct {
	Items   []JournalEntry `json:"items"`
	Next    string         `json:"next,omitempty"`
	Skipped int            `json:"skipped"`
}

func journalKey(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && strings.ToLower(s) == s
}

func (c *Client) readEntry(dir string, who contract.Identity, key string) (JournalEntry, bool) {
	var entry JournalEntry
	path := filepath.Join(dir, key+".json")
	stat, err := os.Lstat(path)
	if err != nil || !stat.Mode().IsRegular() || stat.Size() > 16<<10 {
		return entry, false
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &entry) != nil {
		return entry, false
	}
	return entry, entry.Server == c.cfg.Server && entry.Cluster == who.Cluster && entry.Identity == v.Hash(who.Subject) &&
		entry.ID != "" && !entry.Created.IsZero() && journalKey(entry.Digest) && v.Hash(entry.ID+"."+entry.Digest) == key
}

// Only the local index expires. The server independently retains commands
// referenced by live work. A damaged neighbor must not hide a valid ID.
func (c *Client) rotateJournal(who contract.Identity, dir string, now time.Time) {
	marker := filepath.Join(dir, ".rotation")
	if info, err := os.Lstat(marker); err == nil && now.Sub(info.ModTime()) < 24*time.Hour {
		return
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, file := range files {
		key, ok := strings.CutSuffix(file.Name(), ".json")
		if !ok || !journalKey(key) || !file.Type().IsRegular() {
			continue
		}
		stat, err := file.Info()
		if err != nil || now.Sub(stat.ModTime()) < journalTTL {
			continue
		}
		if entry, ok := c.readEntry(dir, who, key); ok && now.Sub(entry.Created) >= journalTTL {
			_ = os.Remove(filepath.Join(dir, file.Name()))
		}
	}
	f, err := os.CreateTemp(dir, ".rotation-")
	if err == nil {
		_ = f.Close()
		if os.Rename(f.Name(), marker) != nil {
			_ = os.Remove(f.Name())
		}
	}
}

func (c *Client) journalPage(ctx context.Context, after string, limit int) (journalPage, error) {
	page := journalPage{Items: []JournalEntry{}}
	if limit == 0 {
		limit = 30
	}
	if limit < 1 || limit > contract.MaxPageSize || after != "" && !journalKey(after) {
		return page, v.Err(400, "INVALID_PAGE", "invalid journal page")
	}
	token, err := c.token()
	if err != nil {
		return page, err
	}
	who, err := c.identity(ctx, token)
	if err != nil {
		return page, err
	}
	dir := c.directory(who)
	f, err := os.Open(dir)
	if os.IsNotExist(err) {
		return page, nil
	}
	if err != nil {
		return page, err
	}
	defer f.Close()
	// Bound both the selected index and JSON reads. A skipped file still
	// consumes its place on the page so that a corrupt prefix cannot stall it.
	keys := []string{}
	for {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		batch, readErr := f.ReadDir(128)
		if readErr != nil && readErr != io.EOF {
			return page, readErr
		}
		for _, file := range batch {
			key, ok := strings.CutSuffix(file.Name(), ".json")
			if !ok || !file.Type().IsRegular() {
				continue
			}
			if !journalKey(key) {
				if after == "" {
					page.Skipped++
				}
				continue
			}
			if key <= after {
				continue
			}
			i, _ := slices.BinarySearch(keys, key)
			if i <= limit {
				keys = slices.Insert(keys, i, key)
				keys = keys[:min(len(keys), limit+1)]
			}
		}
		if readErr == io.EOF {
			break
		}
	}
	if len(keys) > limit {
		keys = keys[:limit]
		page.Next = keys[limit-1]
	}
	for _, key := range keys {
		if entry, ok := c.readEntry(dir, who, key); ok {
			page.Items = append(page.Items, entry)
		} else {
			page.Skipped++
		}
	}
	return page, nil
}
