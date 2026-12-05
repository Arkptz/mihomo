package adapter

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"sync"
)

const (
	nodeMetadataEnvVar   = "MIHOMO_NODE_METADATA_PATH"
	maxNodeMetadataBytes = 16 << 20
)

type nodeMetadataDocument struct {
	Nodes map[string]json.RawMessage `json:"nodes"`
}

var nodeMetadataCache struct {
	mu    sync.Mutex
	path  string
	info  os.FileInfo
	nodes map[string]json.RawMessage
}

func lookupNodeMetadata(proxyName string) json.RawMessage {
	path := strings.TrimSpace(os.Getenv(nodeMetadataEnvVar))
	if path == "" || proxyName == "" {
		return nil
	}

	nodeMetadataCache.mu.Lock()
	defer nodeMetadataCache.mu.Unlock()

	if nodeMetadataCache.path != path {
		nodeMetadataCache.path = path
		nodeMetadataCache.info = nil
		nodeMetadataCache.nodes = nil
	}

	info, err := os.Stat(path)
	if err != nil || info.IsDir() || info.Size() <= 0 || info.Size() > maxNodeMetadataBytes {
		nodeMetadataCache.info = nil
		nodeMetadataCache.nodes = nil
		return nil
	}

	if nodeMetadataCache.info == nil ||
		!os.SameFile(nodeMetadataCache.info, info) ||
		!nodeMetadataCache.info.ModTime().Equal(info.ModTime()) ||
		nodeMetadataCache.info.Size() != info.Size() {
		raw, err := os.ReadFile(path)
		if err != nil {
			nodeMetadataCache.info = nil
			nodeMetadataCache.nodes = nil
			return nil
		}

		var doc nodeMetadataDocument
		if err := json.Unmarshal(raw, &doc); err != nil || len(doc.Nodes) == 0 {
			nodeMetadataCache.info = info
			nodeMetadataCache.nodes = nil
			return nil
		}

		parsed := make(map[string]json.RawMessage, len(doc.Nodes))
		for name, entry := range doc.Nodes {
			trimmed := bytes.TrimSpace(entry)
			if len(trimmed) < 2 || trimmed[0] != '{' || trimmed[len(trimmed)-1] != '}' {
				continue
			}
			copied := make(json.RawMessage, len(trimmed))
			copy(copied, trimmed)
			parsed[name] = copied
		}
		nodeMetadataCache.info = info
		nodeMetadataCache.nodes = parsed
	}

	entry, ok := nodeMetadataCache.nodes[proxyName]
	if !ok || len(entry) == 0 {
		return nil
	}
	out := make(json.RawMessage, len(entry))
	copy(out, entry)
	return out
}
