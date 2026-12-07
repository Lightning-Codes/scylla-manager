// Copyright (C) 2026 ScyllaDB

package schema

import (
	"crypto/md5"
	"encoding/hex"
	"io/fs"
	"sort"
	"testing"
)

// secureV391History is the exact gocqlx_migrate history of a metadata store
// finalized by the v3.9.1 secure build (contract
// scylla-manager-v3.9.1-greenfield-v1). Checksums are gocqlx's hex MD5 of the
// file content. Production stores already recorded these rows, so a later
// build must keep them as an unchanged prefix of its sorted migration files.
// Otherwise gocqlx stops with "inconsistent migrations" or "was tempered with".
var secureV391History = []struct {
	name     string
	checksum string
}{
	{"001-init_scheduler.cql", "cc86b5da575090314c31bfd58efdf424"},
	{"002-init_repair.cql", "dc589be5d817fd313e0af8af86670f86"},
	{"003-init_cluster.cql", "b28c8a2865464f99682c758f1eb6ec5b"},
	{"004-repair_run_progress_segment_error_start_tokens.cql", "53a5c232e0816b9804fdbd9327614ae7"},
	{"005-drop_repair_config.cql", "aea5165d88aa0991e1bc7e88772d108d"},
	{"006-ssh_user_per_cluster.cql", "252a9e57a7210b5f396d7b70c444c3de"},
	{"007-task_properties_as_blob.cql", "381661e1f859a6a53dfca7552f17b9b4"},
	{"008-drop_repair_unit.cql", "9fa83c93f2c60aaab549b99ed30602f9"},
	{"009-scheduler_remove_task_metadata.cql", "10cfc9fffe1f61f8a2adb11d2b92de1c"},
	{"010-cluster_drop_shard_count.cql", "43ee0ceebdc33a54a62f3646c8b31e08"},
	{"011-cluster_add_host.cql", "2fb656cb2cc5193ec9a5b6467692bda2"},
	{"013-update_ttl.cql", "4f3421eb7afd44fe214bd78485062ebd"},
	{"014-scheduler_rename_interval_days_to_interval_seconds.cql", "63bdb140d4143eb40a675f262bb79134"},
	{"015-cluster_add_known_hosts.cql", "7d99b29eb9f38295e35a188a93122e23"},
	{"016-cluster_drop_host.cql", "0f9ce1d37159779a8d2136463fae7eb0"},
	{"018-empty.cql", "8f297f7d452538c42d7ed93d27331098"},
	{"019-repair_segment_error_pos.cql", "dcffe3546891545e72607c80a39d9ef3"},
	{"v2.0.0.cql", "44db4500f243640260d1bb1f0f9cf162"},
	{"v2.1.0.cql", "f94983b58533ea37ba680d8a6990bb9d"},
	{"v2.2.0.cql", "93e2d45e818cba91c2697a042b5178e1"},
	{"v2.2.3.cql", "1b83b48b7378ce202d7d0b87bcd1f0f0"},
	{"v2.3.0.cql", "d8de94a1af77b485b5ae7eb0cdbf9a6e"},
	{"v2.4.0.cql", "1c4e2ffd4c8a5864773984b2392b79e0"},
	{"v3.0.0.cql", "9d3a44f3eac735ad2db8b9753a7a7ee4"},
	{"v3.1.0.cql", "7cb98d445928959e06fcb9f893f10ad4"},
	{"v3.2.0.cql", "c5de29cd44894e010ceba888b02717b0"},
	{"v3.2.2.cql", "11e0b98c2d756d8b12d9025564b61ace"},
	{"v3.2.6.cql", "6825b785441fb4a860f072a6b40f4468"},
	{"v3.3.1.cql", "fa1480e417fbdc21e1051e86d6466edd"},
	{"v3.4.0.cql", "07dfe811b5b7184f01793e9a03dacea0"},
	{"v3.5.0.cql", "bd8b37f0334dd87a4369e8bb1d29016c"},
	{"v3.6.0.cql", "697a292a7b076b5f0e320d8933a3885c"},
	{"v3.8.0.cql", "b0e5a75891c129c6bb47342e05d57b1f"},
	{"v3.9.1.cql", "2877f95b033ee1027b5d9cea1abb9dfc"},
}

func TestSecureV391HistoryIsPrefixOfEmbeddedMigrations(t *testing.T) {
	names, err := fs.Glob(Files, "*.cql")
	if err != nil {
		t.Fatal(err)
	}
	// gocqlx orders migration files with sort.Strings.
	sort.Strings(names)
	if len(names) < len(secureV391History) {
		t.Fatalf("embedded migrations (%d) are fewer than the v3.9.1 secure history (%d)", len(names), len(secureV391History))
	}
	for i, want := range secureV391History {
		if names[i] != want.name {
			t.Fatalf("migration %d is %q, the v3.9.1 secure history recorded %q", i, names[i], want.name)
		}
		b, err := Files.ReadFile(names[i])
		if err != nil {
			t.Fatal(err)
		}
		sum := md5.Sum(b)
		if got := hex.EncodeToString(sum[:]); got != want.checksum {
			t.Fatalf("migration %q checksum is %s, the v3.9.1 secure history recorded %s", names[i], got, want.checksum)
		}
	}
}
