package sim

import "container/list"

// Cache entries are cumulative block IDs. A lookup stops at the first gap.
type prefixCache struct {
	capacity  int
	entries   map[uint64]*list.Element
	recency   list.List
	evictions int64
}

func (c *prefixCache) match(blocks []uint64) int {
	for i, id := range blocks {
		if c.entries[id] == nil {
			return i
		}
	}
	return len(blocks)
}

func (c *prefixCache) touch(blocks []uint64) {
	for i := len(blocks) - 1; i >= 0; i-- {
		c.recency.MoveToFront(c.entries[blocks[i]])
	}
}

func (c *prefixCache) store(blocks []uint64) {
	for i := min(len(blocks), c.capacity) - 1; i >= 0; i-- {
		id := blocks[i]
		if entry := c.entries[id]; entry != nil {
			c.recency.MoveToFront(entry)
			continue
		}
		if c.entries == nil {
			c.entries = make(map[uint64]*list.Element)
		}
		if len(c.entries) < c.capacity {
			c.entries[id] = c.recency.PushFront(id)
			continue
		}
		oldest := c.recency.Back()
		delete(c.entries, oldest.Value.(uint64))
		oldest.Value = id
		c.entries[id] = oldest
		c.recency.MoveToFront(oldest)
		c.evictions++
	}
}
