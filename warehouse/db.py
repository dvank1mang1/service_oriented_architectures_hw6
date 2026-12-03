from pathlib import Path

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy


def connect(keyspace="warehouse"):
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
        consistency_level=ConsistencyLevel.QUORUM,
        request_timeout=8,
    )
    cluster = Cluster(["cassandra-1", "cassandra-2", "cassandra-3"],
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=4)
    return cluster.connect(keyspace)


def migrate():
    session = connect(None)
    try:
        for path in sorted(Path("migrations").glob("*.cql")):
            for statement in path.read_text().split(";"):
                if statement.strip():
                    session.execute(statement)
    finally:
        session.cluster.shutdown()
