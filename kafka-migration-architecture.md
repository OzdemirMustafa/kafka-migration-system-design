# Kafka Migration Architecture & Execution Plan

## Infrastructure Architecture Diagram

```mermaid
graph TB
    subgraph "VMware vSphere Cluster"
        subgraph "Current Production (Blue)"
            subgraph "Network Zone A - 10.1.0.0/16"
                ZK1[ZooKeeper-1<br/>10.1.1.10]
                ZK2[ZooKeeper-2<br/>10.1.1.11]
                ZK3[ZooKeeper-3<br/>10.1.1.12]
            end
            
            subgraph "Broker Zone A"
                B1[Broker-1<br/>32GB RAM<br/>8vCPU]
                B2[Broker-2<br/>32GB RAM<br/>8vCPU]
                B3[Broker-3<br/>32GB RAM<br/>8vCPU]
                BN[Broker-N<br/>..100+]
            end
            
            subgraph "Storage Layer A"
                VSAN1[vSAN Datastore-1<br/>500TB]
                NFS1[NFS Mount-1<br/>Log Segments]
            end
        end
        
        subgraph "New Production (Green)"
            subgraph "Network Zone B - 10.2.0.0/16"
                NZK1[New-ZK-1<br/>10.2.1.10]
                NZK2[New-ZK-2<br/>10.2.1.11]
                NZK3[New-ZK-3<br/>10.2.1.12]
            end
            
            subgraph "Broker Zone B"
                NB1[New-Broker-1<br/>64GB RAM<br/>16vCPU]
                NB2[New-Broker-2<br/>64GB RAM<br/>16vCPU]
                NB3[New-Broker-3<br/>64GB RAM<br/>16vCPU]
                NBN[New-Broker-N<br/>..100+]
            end
            
            subgraph "Storage Layer B"
                VSAN2[vSAN Datastore-2<br/>1PB SSD]
                NFS2[NFS Mount-2<br/>Optimized]
            end
        end
    end
    
    subgraph "Migration Components"
        MM[MirrorMaker 2.0<br/>Cluster]
        RC[Replication<br/>Controller]
        MON[Monitoring<br/>Stack]
    end
    
    subgraph "Application Layer"
        P1[Producer-1]
        P2[Producer-2]
        C1[Consumer-1]
        C2[Consumer-2]
        LB[Load Balancer<br/>HAProxy]
    end
    
    ZK1 -.-> B1
    ZK2 -.-> B2
    ZK3 -.-> B3
    
    B1 --> VSAN1
    B2 --> VSAN1
    B3 --> NFS1
    
    NZK1 -.-> NB1
    NZK2 -.-> NB2
    NZK3 -.-> NB3
    
    NB1 --> VSAN2
    NB2 --> VSAN2
    NB3 --> NFS2
    
    B1 <--> MM
    B2 <--> MM
    B3 <--> MM
    MM <--> NB1
    MM <--> NB2
    MM <--> NB3
    
    LB --> B1
    LB --> B2
    LB -.->|Migration|NB1
    LB -.->|Migration|NB2
    
    P1 --> LB
    P2 --> LB
    C1 --> LB
    C2 --> LB
    
    RC --> MM
    MON --> B1
    MON --> NB1
```

## Topic & Partition Migration Flow

```mermaid
graph LR
    subgraph "Source Cluster"
        subgraph "Topic: orders"
            OP0[Partition-0<br/>Leader: B1]
            OP1[Partition-1<br/>Leader: B2]
            OP2[Partition-2<br/>Leader: B3]
        end
        
        subgraph "Topic: events"
            EP0[Partition-0<br/>Leader: B2]
            EP1[Partition-1<br/>Leader: B3]
            EP2[Partition-2<br/>Leader: B1]
        end
    end
    
    subgraph "MirrorMaker 2.0"
        MM1[MM-Instance-1<br/>orders.*]
        MM2[MM-Instance-2<br/>events.*]
        OFF[Offset<br/>Translator]
    end
    
    subgraph "Target Cluster"
        subgraph "Topic: orders"
            NOP0[Partition-0<br/>Leader: NB1]
            NOP1[Partition-1<br/>Leader: NB2]
            NOP2[Partition-2<br/>Leader: NB3]
        end
        
        subgraph "Topic: events"
            NEP0[Partition-0<br/>Leader: NB2]
            NEP1[Partition-1<br/>Leader: NB3]
            NEP2[Partition-2<br/>Leader: NB1]
        end
    end
    
    OP0 -->|Replicate| MM1
    OP1 -->|Replicate| MM1
    OP2 -->|Replicate| MM1
    
    EP0 -->|Replicate| MM2
    EP1 -->|Replicate| MM2
    EP2 -->|Replicate| MM2
    
    MM1 -->|Write| NOP0
    MM1 -->|Write| NOP1
    MM1 -->|Write| NOP2
    
    MM2 -->|Write| NEP0
    MM2 -->|Write| NEP1
    MM2 -->|Write| NEP2
    
    MM1 --> OFF
    MM2 --> OFF
    OFF -->|Sync| Target
```

# Migration Night Runbook

## Pre-Migration Checklist (Day -1)
```bash
[ ] Freeze all Kafka configuration changes
[ ] Take full backup of ZooKeeper
[ ] Export all topic configurations
[ ] Export consumer group offsets
[ ] Verify rollback scripts
[ ] Test monitoring alerts
[ ] Prepare war room (physical/virtual)
[ ] Notify all stakeholders
```

## Migration Night Execution Plan

### 22:00 - START MIGRATION WINDOW

#### Phase 0: Initial Setup (22:00 - 23:00)
```bash
# 1. War Room Setup
- Primary: Site Reliability Team (3 engineers)
- Secondary: Application Teams (2 engineers per team)
- Support: Network, Storage, VMware teams

# 2. Communication Channels
- Primary: Slack #kafka-migration
- Backup: Teams Channel
- Escalation: Phone Bridge

# 3. Initial Health Check
./scripts/health_check.sh --cluster production
./scripts/backup_verify.sh --validate all
```

### Phase 1: New Cluster Deployment (23:00 - 00:30)

#### 23:00 - Deploy New Infrastructure
```bash
# Deploy New ZooKeeper Ensemble
ansible-playbook -i inventory/production deploy-zookeeper.yml \
  --tags new_cluster \
  --extra-vars "zk_version=3.8.0"

# Verify ZooKeeper
for i in {10..12}; do
  echo "ruok" | nc 10.2.1.$i 2181
done

# Deploy New Kafka Brokers
ansible-playbook -i inventory/production deploy-kafka.yml \
  --tags new_cluster \
  --extra-vars "kafka_version=3.5.0" \
  --limit "new_brokers[0:10]"  # Rolling deployment
```

#### 23:45 - Configure MirrorMaker 2.0
```yaml
# mm2-config.yml
clusters:
  - name: source
    bootstrap.servers: 10.1.1.10:9092,10.1.1.11:9092
  - name: target  
    bootstrap.servers: 10.2.1.10:9092,10.2.1.11:9092

replication:
  - source: source
    target: target
    topics: ".*"
    groups: ".*"
    sync.group.offsets.enabled: true
    emit.checkpoints.enabled: true
    sync.topic.configs.enabled: true
```

### Phase 2: Start Replication (00:30 - 02:00)

#### 00:30 - Initialize MirrorMaker
```bash
# Start MirrorMaker instances
for i in {1..10}; do
  kafka-mirror-maker.sh \
    --config mm2-config.yml \
    --name mm2-instance-$i &
done

# Monitor replication lag
watch -n 5 './scripts/check_replication_lag.sh'
```

#### 01:00 - Validation Checkpoint
```bash
# Verify topic creation
kafka-topics.sh --bootstrap-server 10.2.1.10:9092 --list

# Compare topic counts
SOURCE_TOPICS=$(kafka-topics.sh --bootstrap-server 10.1.1.10:9092 --list | wc -l)
TARGET_TOPICS=$(kafka-topics.sh --bootstrap-server 10.2.1.10:9092 --list | wc -l)

# Check partition assignments
kafka-reassign-partitions.sh --verify \
  --bootstrap-server 10.2.1.10:9092
```

### Phase 3: Consumer Migration (02:00 - 03:00)

#### 02:00 - Stop Consumer Groups (Batch 1)
```bash
# Stop low-priority consumers first
systemctl stop kafka-consumer-batch-processing
systemctl stop kafka-consumer-analytics

# Wait for lag to clear
while [ $(check_consumer_lag.sh --group batch-processing) -gt 0 ]; do
  sleep 5
done
```

#### 02:15 - Switch Consumer Configuration
```bash
# Update consumer configurations
ansible-playbook -i inventory/production \
  update-consumers.yml \
  --tags switch_cluster \
  --extra-vars "target_cluster=new"

# Restart consumers with new config
systemctl start kafka-consumer-batch-processing
systemctl start kafka-consumer-analytics
```

### Phase 4: Producer Migration (03:00 - 04:10)

#### 03:00 - Enable Dual Write
```java
// Producer configuration for dual-write
Properties props = new Properties();
props.put("bootstrap.servers", "10.1.1.10:9092,10.2.1.10:9092");
props.put("enable.idempotence", "true");
props.put("acks", "all");
```

#### 03:15 - Gradual Producer Switch
```bash
# Switch 10% traffic
./scripts/traffic_switch.sh --percentage 10 --cluster new

# Monitor for 10 minutes
sleep 600

# If stable, increase to 50%
./scripts/traffic_switch.sh --percentage 50 --cluster new

# Monitor for 10 minutes
sleep 600

# Full switch
./scripts/traffic_switch.sh --percentage 100 --cluster new
```

### Phase 5: Final Cutover (04:10 - 05:30)

#### 04:40 - DNS Switch
```bash
# Update DNS records
nsupdate <<EOF
server dns-master.company.com
zone company.com
update delete kafka.company.com A
update add kafka.company.com 60 A 10.2.1.10
update add kafka.company.com 60 A 10.2.1.11
send
EOF

# Verify DNS propagation
for ns in ns1 ns2 ns3; do
  dig @$ns.company.com kafka.company.com
done
```

#### 05:00 - Validation & Monitoring
```bash
# Run comprehensive health checks
./scripts/migration_validator.sh --full

# Check all critical metrics
- Message throughput: > 100K msgs/sec
- End-to-end latency: < 100ms
- Consumer lag: < 10K messages
- Under-replicated partitions: 0
```

### Phase 6: Rollback Decision Point (05:30)

#### GO/NO-GO Decision
```yaml
Success Criteria:
  ✓ All topics replicated
  ✓ Consumer groups operational
  ✓ No data loss detected
  ✓ Performance meets SLA
  ✓ No critical alerts

If ANY criteria fails:
  → Execute rollback procedure
```

### Rollback Procedure (If Needed)
```bash
# 1. Stop all producers to new cluster
ansible-playbook -i inventory/production stop-producers.yml

# 2. Revert DNS
nsupdate < dns_rollback.txt

# 3. Switch consumers back
ansible-playbook -i inventory/production \
  update-consumers.yml \
  --tags switch_cluster \
  --extra-vars "target_cluster=old"

# 4. Resume old cluster operations
systemctl start kafka-producer-all
```

## Post-Migration Tasks (Day +1)

```bash
# 1. Performance tuning
kafka-configs.sh --bootstrap-server 10.2.1.10:9092 \
  --alter --entity-type brokers \
  --add-config num.io.threads=16,num.network.threads=16

# 2. Decommission old cluster (after 7 days)
ansible-playbook -i inventory/production \
  decommission-old-cluster.yml \
  --check  # Dry run first

# 3. Documentation update
- Update runbooks
- Update monitoring dashboards
- Update disaster recovery plans
```

## Emergency Contacts

| Role | Name | Phone | Escalation |
|------|------|-------|------------|
| Migration Lead | You | +90-XXX | Primary |
| Kafka SME | Team Lead | +90-XXX | Secondary |
| VMware Admin | Admin | +90-XXX | Infrastructure |
| Network Team | NOC | +90-XXX | Network Issues |
| Management | Director | +90-XXX | Business Decision |