package pool

import "iter"

// AllSettled reports whether every instance has finished at least one
// connection attempt, successful or not.
func AllSettled[M any](states iter.Seq[InstanceState[M]]) bool {
	for st := range states {
		if st.Health == HealthConnecting {
			return false
		}
	}
	return true
}

// AllReady reports whether every instance is ready. It is false for an
// empty pool.
func AllReady[M any](states iter.Seq[InstanceState[M]]) bool {
	n := 0
	for st := range states {
		if st.Health != HealthReady {
			return false
		}
		n++
	}
	return n > 0
}

// HasMaster reports whether there is a ready master that is not fenced.
func HasMaster[M any](states iter.Seq[InstanceState[M]]) bool {
	for st := range states {
		if st.Health == HealthReady && !st.Fenced && st.Role == RoleMaster {
			return true
		}
	}
	return false
}

// Quorum returns a condition that is true when at least n instances are
// ready.
func Quorum[M any](n int) func(iter.Seq[InstanceState[M]]) bool {
	return func(states iter.Seq[InstanceState[M]]) bool {
		ready := 0
		for st := range states {
			if st.Health == HealthReady {
				ready++
			}
		}
		return ready >= n
	}
}

// matchesMode reports whether a ready instance with the role can serve the
// mode, including fallbacks of the Prefer modes.
func matchesMode(mode Mode, role Role) bool {
	switch mode {
	case ModeAny, ModePreferRW, ModePreferRO:
		return true
	case ModeRW:
		return role == RoleMaster
	case ModeRO:
		return role == RoleReplica
	default:
		return false
	}
}

// readyFor returns a condition that is true when a ready instance can serve
// the mode. A fenced instance counts only if withFenced is true.
func readyFor[M any](mode Mode, withFenced bool) func(iter.Seq[InstanceState[M]]) bool {
	return func(states iter.Seq[InstanceState[M]]) bool {
		for st := range states {
			if st.Health == HealthReady && (withFenced || !st.Fenced) && matchesMode(mode, st.Role) {
				return true
			}
		}
		return false
	}
}
