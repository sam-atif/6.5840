package lock

import (
	"6.5840/kvsrv1/rpc"

	kvtest "6.5840/kvtest1"
)

type Lock struct {
	ck       kvtest.IKVClerk
	lockName string
}

const (
	Released = "Released"
	Acquired = "Acquired"
)

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, lockName: lockname}
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	for {
		status, version, err := lk.ck.Get(lk.lockName)
		if (err == rpc.OK && status == Released) || err == rpc.ErrNoKey {
			err := lk.ck.Put(lk.lockName, Acquired, version)
			if err == rpc.OK || err == rpc.ErrMaybe {
				break
			}
		}
	}
}

func (lk *Lock) Release() {
	for {
		status, version, err := lk.ck.Get(lk.lockName)
		if err == rpc.OK && status == Acquired {
			err := lk.ck.Put(lk.lockName, Released, version)
			if err == rpc.OK || err == rpc.ErrMaybe {
				break
			}
		} else if err != rpc.ErrNoKey {
			continue
		} else {
			break
		}
	}
}
