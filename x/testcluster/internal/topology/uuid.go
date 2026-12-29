package topology

import (
	"github.com/google/uuid"
)

// InstanceUUID returns the UUID of an instance. It depends only on the name,
// so it can be used to tell which instance has answered.
func InstanceUUID(instance string) string {
	return nameUUID("instance", instance)
}

// ReplicasetUUID returns the UUID of a replicaset. It depends only on the
// name and never matches a UUID of an instance.
func ReplicasetUUID(replicaset string) string {
	return nameUUID("replicaset", replicaset)
}

// nameUUID returns a UUID of version 5. Every kind of names has its own
// namespace.
func nameUUID(kind, name string) string {
	namespace := uuid.NewSHA1(uuid.NameSpaceURL,
		[]byte("https://github.com/tarantool/go-tarantool/x/testcluster/"+kind))

	return uuid.NewSHA1(namespace, []byte(name)).String()
}
