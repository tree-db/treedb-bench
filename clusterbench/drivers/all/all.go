// Package all registers all built-in clusterbench consensus drivers.
package all

import (
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/dragonboat"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/etcdmultiraft"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/s3cas"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/safekeeper"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/treedbcluster"
)
