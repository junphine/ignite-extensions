package de.bwaldvogel.mongo.backend;

public enum IndexStatus {
    BUILDING, DOES_NOT_EXIST, DELETING, FAILED, PENDING, READY, STALE, HIDDEN
    // An index in the READY state is always queryable.
}
