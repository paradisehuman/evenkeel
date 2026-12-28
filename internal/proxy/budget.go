package proxy

import "sync/atomic"

// budget limits retries to a fraction of normal traffic. Without it, a
// backend outage multiplies load by max_attempts at the worst moment.
//
// Tokens are counted in thousandths so that a ratio such as 0.2 stays exact.
type budget struct {
	tokens  atomic.Int64
	deposit int64
	limit   int64
}

const token = 1000

// newBudget starts full, so that a quiet balancer can still retry.
func newBudget(ratio float64, burst int) *budget {
	b := &budget{deposit: int64(ratio * token), limit: int64(burst) * token}
	b.tokens.Store(b.limit)
	return b
}

// earn is called once for every client request.
func (b *budget) earn() {
	for {
		cur := b.tokens.Load()
		if cur >= b.limit { // the usual case: full, and nothing to write
			return
		}
		if b.tokens.CompareAndSwap(cur, min(b.limit, cur+b.deposit)) {
			return
		}
	}
}

// spend takes one retry out of the budget, or reports that none is left.
func (b *budget) spend() bool {
	for {
		cur := b.tokens.Load()
		if cur < token {
			return false
		}
		if b.tokens.CompareAndSwap(cur, cur-token) {
			return true
		}
	}
}
