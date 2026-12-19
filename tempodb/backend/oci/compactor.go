package oci

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/grafana/tempo/tempodb/backend"
)

// MarkBlockCompacted moves the block's meta.json to meta.compacted.json.
func (rw *OCI) MarkBlockCompacted(blockID uuid.UUID, tenantID string) error {
	if len(tenantID) == 0 {
		return backend.ErrEmptyTenantID
	}
	if blockID == uuid.Nil {
		return backend.ErrEmptyBlockID
	}

	metaFilename := backend.MetaFileName(blockID, tenantID, rw.cfg.Prefix)
	compactedMetaFilename := backend.CompactedMetaFileName(blockID, tenantID, rw.cfg.Prefix)
	ctx := context.TODO()

	src, _, _, err := rw.readAll(ctx, metaFilename)
	if err != nil {
		return readError(err)
	}

	if err = rw.put(ctx, compactedMetaFilename, src); err != nil {
		return err
	}

	// metaFilename is already prefixed, so delete it verbatim.
	return rw.deleteRaw(ctx, metaFilename)
}

// ClearBlock deletes every object of the block.
func (rw *OCI) ClearBlock(blockID uuid.UUID, tenantID string) error {
	if len(tenantID) == 0 {
		return backend.ErrEmptyTenantID
	}
	if blockID == uuid.Nil {
		return backend.ErrEmptyBlockID
	}

	ctx := context.TODO()
	prefix := backend.RootPath(blockID, tenantID, rw.cfg.Prefix) + dir

	var warning error
	names, err := rw.listNames(ctx, prefix)
	if err != nil {
		warning = err
	}
	for _, name := range names {
		// names from the listing are already prefixed.
		if err := rw.deleteRaw(ctx, name); err != nil && !errors.Is(err, backend.ErrDoesNotExist) {
			warning = err
		}
	}
	return warning
}

// CompactedBlockMeta returns the compacted meta of the block, with CompactedTime set to when it was written.
func (rw *OCI) CompactedBlockMeta(blockID uuid.UUID, tenantID string) (*backend.CompactedBlockMeta, error) {
	if len(tenantID) == 0 {
		return nil, backend.ErrEmptyTenantID
	}
	if blockID == uuid.Nil {
		return nil, backend.ErrEmptyBlockID
	}

	name := backend.CompactedMetaFileName(blockID, tenantID, rw.cfg.Prefix)
	b, modTime, _, err := rw.readAll(context.Background(), name)
	if err != nil {
		return nil, readError(err)
	}

	out := &backend.CompactedBlockMeta{}
	if err = json.Unmarshal(b, out); err != nil {
		return nil, fmt.Errorf("decoding compacted block meta: %w", err)
	}
	out.CompactedTime = modTime
	return out, nil
}
