package lock

import (
	"time"

	"6.5840/kvsrv1/rpc"

	kvtest "6.5840/kvtest1"
)

type Lock struct {
	ck          kvtest.IKVClerk
	lockName    string
	acquiredVal string
}

const (
	Acquired = "Acquired"
	Released = "Released"
)

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, lockName: lockname, acquiredVal: Acquired + "_" + kvtest.RandValue(10)}
	return lk
}

func (lk *Lock) Acquire() {
	for {
		status, version, err := lk.ck.Get(lk.lockName)
		if (err == rpc.OK && status == Released) || err == rpc.ErrNoKey {
			err := lk.ck.Put(lk.lockName, lk.acquiredVal, version)
			if err == rpc.OK {
				break
			}
		} else if err == rpc.OK && status == lk.acquiredVal {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	for {
		status, version, err := lk.ck.Get(lk.lockName)
		if err == rpc.OK && status == lk.acquiredVal {
			err := lk.ck.Put(lk.lockName, Released, version)
			// ErrMaybe will happen only in the case of the rpc request reached the server but the reply dropped down.
			// while the client hold the lock, no other client writes to it or bump up the version
			if err == rpc.OK || err == rpc.ErrMaybe {
				break
			}
		} else if (err == rpc.OK && status != lk.acquiredVal) || err == rpc.ErrNoKey {
			// we can't release a non aquired lock
			break
		}
	}
}
