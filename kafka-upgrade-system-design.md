# Kafka Upgrade System Design - 100+ Server Migration

## Executive Summary

Bu dokümanda VMware on-premise altyapısında çalışan 100+ Kafka sunucusunun zero-downtime upgrade stratejisi ele alınmaktadır. Blue-Green deployment pattern'i kullanılarak risk minimize edilecek şekilde adım adım yaklaşım benimsenmiştir.

---

## 1. Current State Assessment

### 1.1 Infrastructure Overview
- **VMware Environment**: vSphere clusters across multiple data centers
- **Kafka Scale**: 100+ broker instances
- **Current Version**: Legacy Kafka with ZooKeeper dependency
- **Target Version**: Latest Kafka with KRaft mode
- **Storage**: SAN/NAS with tiered storage strategy

### 1.2 Component Inventory
```
┌─────────────────────────────────────────────────────────────┐
│                 Current Kafka Ecosystem                     │
├─────────────────────────────────────────────────────────────┤
│  Load Balancer (F5/HAProxy)                                │
│  ┌─────────────────────────────────────────────────────┐   │
│  │           Kafka Brokers (100+ VMs)                 │   │
│  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐         │   │
│  │  │ BR1 │ │ BR2 │ │ BR3 │ │ ... │ │BR100│         │   │
│  │  └─────┘ └─────┘ └─────┘ └─────┘ └─────┘         │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │         ZooKeeper Ensemble (15 VMs)                │   │
│  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐         │   │
│  │  │ ZK1 │ │ ZK2 │ │ ZK3 │ │ ... │ │ ZK15│         │   │
│  │  └─────┘ └─────┘ └─────┘ └─────┘ └─────┘         │   │
│  └─────────────────────────────────────────────────────┘   │
│                                                             │
│  ┌─────────────────────────────────────────────────────┐   │
│  │      Supporting Components                          │   │
│  │  - Schema Registry (5 VMs)                         │   │
│  │  - Kafka Connect (20 VMs)                          │   │
│  │  - KSQL/Kafka Streams Apps (30 VMs)                │   │
│  │  - Monitoring Stack (10 VMs)                       │   │
│  └─────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

---

## 2. Target Architecture

### 2.1 Blue-Green Migration Strategy

```
┌───────────────────────────────────────────────────────────────────────────┐
│                        Blue-Green Migration Architecture                   │
├───────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │                    Load Balancer Layer                             │ │
│  │  ┌─────────────┐    Traffic Split Control    ┌─────────────┐       │ │
│  │  │     F5      │  ◄────────────────────────► │   HAProxy   │       │ │
│  │  │  (External) │                             │ (Internal)  │       │ │
│  │  └─────────────┘                             └─────────────┘       │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
│                          │                         │                     │
│                          ▼                         ▼                     │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │                  GREEN (Current)                                    │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  Kafka Cluster (Legacy)                                   │   │ │
│  │  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐                 │   │ │
│  │  │  │ BR1 │ │ BR2 │ │ BR3 │ │ ... │ │BR100│                 │   │ │
│  │  │  └─────┘ └─────┘ └─────┘ └─────┘ └─────┘                 │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  ZooKeeper Ensemble (15 VMs)                               │   │ │
│  │  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐                 │   │ │
│  │  │  │ ZK1 │ │ ZK2 │ │ ZK3 │ │ ... │ │ ZK15│                 │   │ │
│  │  │  └─────┘ └─────┘ └─────┘ └─────┘ └─────┘                 │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
│                                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │                    BLUE (New)                                      │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  Kafka Cluster (KRaft Mode)                                │   │ │
│  │  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐           │   │ │
│  │  │  │ BR1 │ │ BR2 │ │ BR3 │ │ ... │ │BR100│ │BR101│           │   │ │
│  │  │  └─────┘ └─────┘ └─────┘ └─────┘ └─────┘ └─────┘           │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  │  ┌─────────────────────────────────────────────────────────────┐   │ │
│  │  │  KRaft Controllers (7 VMs)                                 │   │ │
│  │  │  ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐ ┌─────┐                 │   │ │
│  │  │  │ C1  │ │ C2  │ │ C3  │ │ C4  │ │ C5  │                 │   │ │
│  │  │  └─────┘ └─────┘ └─────┘ └─────┘ └─────┘                 │   │ │
│  │  └─────────────────────────────────────────────────────────────┘   │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
│                                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐ │
│  │                 MirrorMaker2 Replication                           │ │
│  │  GREEN ◄──────────────────────────────────────────────────► BLUE   │ │
│  └─────────────────────────────────────────────────────────────────────┘ │
└───────────────────────────────────────────────────────────────────────────┘
```

### 2.2 VMware Infrastructure Design

**Resource Allocation:**
- **DRS Rules**: Anti-affinity rules for broker VMs
- **Storage Policy**: Tiered storage (NVMe SSD for logs, SAS HDD for retention)
- **Network Segments**: Isolated VLANs for Kafka traffic
- **HA Configuration**: VM restart policies, admission control

**VM Specifications:**
```yaml
Kafka Broker VMs (100+ instances):
  CPU: 16 vCPUs (dedicated cores)
  Memory: 32GB RAM
  Storage: 
    - OS: 100GB SSD
    - Kafka Logs: 2TB NVMe SSD
    - Long-term: 5TB SAS HDD
  Network: 10Gb dedicated NICs
  
KRaft Controller VMs (7 instances):
  CPU: 8 vCPUs
  Memory: 16GB RAM
  Storage: 500GB SSD
  Network: 1Gb NICs
```

---

## 3. Migration Phases

### Phase 1: Infrastructure Preparation (Week 1-2)

#### 1.1 VMware Environment Setup
- **New VM Deployment**: Deploy 100+ new broker VMs
- **Network Configuration**: Setup isolated VLANs for Blue environment
- **Storage Provisioning**: Allocate tiered storage for new VMs
- **DRS Configuration**: Setup anti-affinity rules

#### 1.2 Blue Environment Deployment
- **KRaft Controller Setup**: Deploy 7 controller VMs
- **Broker Deployment**: Deploy brokers in batches (10 at a time)
- **Validation**: Test each batch before proceeding

### Phase 2: Data Replication (Week 3-4)

#### 2.1 MirrorMaker2 Setup
```
┌─────────────────────────────────────────────────────────┐
│              MirrorMaker2 Architecture                  │
├─────────────────────────────────────────────────────────┤
│  Green Cluster          │    Blue Cluster              │
│  ┌─────────────────┐    │    ┌─────────────────┐       │
│  │ Topic-A         │────┼───►│ Topic-A         │       │
│  │ - Partition 0   │    │    │ - Partition 0   │       │
│  │ - Partition 1   │    │    │ - Partition 1   │       │
│  │ - Partition 2   │    │    │ - Partition 2   │       │
│  └─────────────────┘    │    └─────────────────┘       │
│                         │                              │
│  ┌─────────────────────────────────────────────────┐   │
│  │           MM2 Connector Cluster               │   │
│  │  ┌─────────┐ ┌─────────┐ ┌─────────┐         │   │
│  │  │  MM2-1  │ │  MM2-2  │ │  MM2-3  │         │   │
│  │  │(Source) │ │(Replica)│ │(Offset) │         │   │
│  │  └─────────┘ └─────────┘ └─────────┘         │   │
│  └─────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────┘
```

#### 2.2 Replication Configuration
- **Exactly-once semantics** for critical topics
- **Throughput throttling** to prevent impact on source
- **Offset synchronization** for seamless consumer migration
- **ACL replication** for security consistency

### Phase 3: Consumer Migration (Week 5-6)

#### 3.1 Consumer Group Migration Strategy
```
┌─────────────────────────────────────────────────────────┐
│            Consumer Migration Flow                      │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  Phase 1: Canary (10%)                                 │
│  ┌─────────────────────────────────────────────────┐   │
│  │ Low-Risk Consumer Groups                        │   │
│  │ ┌─────────┐ ┌─────────┐ ┌─────────┐             │   │
│  │ │Analytics│ │Audit Log│ │Metrics  │ ────► Blue │   │
│  │ │Consumer │ │Consumer │ │Consumer │             │   │
│  │ └─────────┘ └─────────┘ └─────────┘             │   │
│  └─────────────────────────────────────────────────┘   │
│                                                         │
│  Phase 2: Progressive (50%)                            │
│  ┌─────────────────────────────────────────────────┐   │
│  │ Medium-Risk Consumer Groups                     │   │
│  │ ┌─────────┐ ┌─────────┐ ┌─────────┐             │   │
│  │ │Business │ │Report   │ │ETL      │ ────► Blue │   │
│  │ │Logic    │ │Engine   │ │Pipeline │             │   │
│  │ └─────────┘ └─────────┘ └─────────┘             │   │
│  └─────────────────────────────────────────────────┘   │
│                                                         │
│  Phase 3: Critical (100%)                             │
│  ┌─────────────────────────────────────────────────┐   │
│  │ High-Risk Consumer Groups                       │   │
│  │ ┌─────────┐ ┌─────────┐ ┌─────────┐             │   │
│  │ │Payment  │ │Order    │ │User     │ ────► Blue │   │
│  │ │Service  │ │Service  │ │Service  │             │   │
│  │ └─────────┘ └─────────┘ └─────────┘             │   │
│  └─────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────┘
```

### Phase 4: Producer Migration (Week 7)

#### 4.1 Producer Migration Strategy
- **Dual-Write Strategy**: Critical applications use dual-write temporarily
- **Non-critical applications**: Direct migration
- **Validation mechanisms**: Data consistency checks

### Phase 5: Traffic Switchover (Week 8)

#### 5.1 Load Balancer Configuration
```yaml
Traffic Distribution:
  Initial: 
    Green: 100%
    Blue: 0%
  Canary:
    Green: 90%
    Blue: 10%
  Progressive:
    Green: 50%
    Blue: 50%
  Final:
    Green: 0%
    Blue: 100%
```

---

## 4. Component Configuration

### 4.1 Kafka Brokers Configuration
```yaml
Broker Configuration:
  num.network.threads: 8
  num.io.threads: 16
  socket.send.buffer.bytes: 102400
  socket.receive.buffer.bytes: 102400
  socket.request.max.bytes: 104857600
  log.dirs: /kafka-logs
  num.partitions: 3
  num.recovery.threads.per.data.dir: 1
  offsets.topic.replication.factor: 3
  transaction.state.log.replication.factor: 3
  transaction.state.log.min.isr: 2
  log.retention.hours: 168
  log.segment.bytes: 1073741824
  log.retention.check.interval.ms: 300000
  zookeeper.connect: zk1:2181,zk2:2181,zk3:2181
```

### 4.2 ZooKeeper Configuration
```yaml
ZooKeeper Configuration:
  tickTime: 2000
  initLimit: 10
  syncLimit: 5
  dataDir: /var/lib/zookeeper
  clientPort: 2181
  maxClientCnxns: 60
  autopurge.snapRetainCount: 3
  autopurge.purgeInterval: 1
```

### 4.3 KRaft Controller Configuration
```yaml
KRaft Controller Configuration:
  process.roles: controller
  node.id: 1
  controller.quorum.voters: 1@controller1:9093,2@controller2:9093,3@controller3:9093
  controller.listener.names: CONTROLLER
  listeners: CONTROLLER://controller1:9093
  inter.broker.listener.name: PLAINTEXT
  advertised.listeners: PLAINTEXT://broker1:9092
  listener.security.protocol.map: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
  num.network.threads: 3
  num.io.threads: 8
  socket.send.buffer.bytes: 102400
  socket.receive.buffer.bytes: 102400
  socket.request.max.bytes: 104857600
  log.dirs: /kafka-logs
  num.partitions: 1
  num.recovery.threads.per.data.dir: 1
  offsets.topic.replication.factor: 3
  transaction.state.log.replication.factor: 3
  transaction.state.log.min.isr: 2
  log.retention.hours: 168
  log.segment.bytes: 1073741824
  log.retention.check.interval.ms: 300000
```

### 4.4 Topic Configuration
```yaml
Topic Configuration:
  Default Topics:
    - __consumer_offsets (compacted)
    - __transaction_state (compacted)
    - _schemas (compacted)
  
  Application Topics:
    - user-events (3 partitions, 3 replicas)
    - order-events (6 partitions, 3 replicas)
    - payment-events (3 partitions, 3 replicas)
    - audit-logs (12 partitions, 3 replicas)
    - metrics-data (24 partitions, 3 replicas)
```

---

## 5. Monitoring & Alerting

### 5.1 Critical Metrics
```yaml
Performance Metrics:
  - Throughput: Messages/second per topic
  - Latency: End-to-end message latency (p95, p99)
  - Consumer Lag: Real-time lag monitoring
  - Error Rate: Failed requests/total requests

Infrastructure Metrics:
  - CPU Utilization: < 70% average
  - Memory Usage: < 80% average
  - Disk I/O: IOPS and throughput
  - Network: Bandwidth utilization

SLA Targets:
  - Availability: 99.99% uptime
  - Data Loss: Zero tolerance
  - Latency: p99 < 100ms
  - Recovery Time: RTO < 15 minutes
```

### 5.2 Monitoring Stack
```
┌─────────────────────────────────────────────────────────┐
│              Monitoring Stack Architecture              │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  ┌─────────────────────────────────────────────────┐   │
│  │              Data Collection Layer              │   │
│  │  ┌─────────────────────────────────────────┐   │   │
│  │  │ Kafka JMX Metrics                       │   │   │
│  │  │ - Broker metrics                        │   │   │
│  │  │ - Topic/Partition metrics               │   │   │
│  │  │ - Consumer lag                          │   │   │
│  │  │ - Producer performance                  │   │   │
│  │  └─────────────────────────────────────────┘   │   │
│  │  ┌─────────────────────────────────────────┐   │   │
│  │  │ Infrastructure Metrics                  │   │   │
│  │  │ - VM performance (vSphere)              │   │   │
│  │  │ - Network utilization                   │   │   │
│  │  │ - Storage I/O                           │   │   │
│  │  │ - ESXi host health                      │   │   │
│  │  └─────────────────────────────────────────┘   │   │
│  └─────────────────────────────────────────────────┘   │
│                        │                               │
│                        ▼                               │
│  ┌─────────────────────────────────────────────────┐   │
│  │            Processing Layer                     │   │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ │   │
│  │  │Prometheus   │ │InfluxDB     │ │Elasticsearch│ │   │
│  │  │(Metrics)    │ │(Time Series)│ │(Logs)       │ │   │
│  │  └─────────────┘ └─────────────┘ └─────────────┘ │   │
│  └─────────────────────────────────────────────────┘   │
│                        │                               │
│                        ▼                               │
│  ┌─────────────────────────────────────────────────┐   │
│  │           Visualization Layer                   │   │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ │   │
│  │  │   Grafana   │ │   Kibana    │ │Custom       │ │   │
│  │  │(Dashboards) │ │(Log Search) │ │Dashboards   │ │   │
│  │  └─────────────┘ └─────────────┘ └─────────────┘ │   │
│  └─────────────────────────────────────────────────┘   │
│                        │                               │
│                        ▼                               │
│  ┌─────────────────────────────────────────────────┐   │
│  │             Alerting Layer                      │   │
│  │  ┌─────────────┐ ┌─────────────┐ ┌─────────────┐ │   │
│  │  │AlertManager │ │PagerDuty    │ │Slack        │ │   │
│  │  │(Rules)      │ │(Escalation) │ │(Notifications)│ │   │
│  │  └─────────────┘ └─────────────┘ └─────────────┘ │   │
│  └─────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────┘
```

---

## 6. Risk Management & Rollback

### 6.1 Risk Assessment
```yaml
High Risk Scenarios:
  - Data Loss during Migration
  - Network Partition between DCs
  - Storage System Failure
  - Cascade Application Failures

Mitigation Strategies:
  - Comprehensive testing
  - Detailed rollback procedures
  - 24/7 monitoring
  - Automated alerting
```

### 6.2 Rollback Strategy
```yaml
Rollback Triggers:
  - Performance degradation > 20%
  - Data inconsistency detected
  - Application errors > 5%
  - Infrastructure failures

Rollback Procedures:
  - Immediate traffic switch to Green
  - Stop MirrorMaker2 replication
  - Validate data consistency
  - Restore from backup if needed
```

---

## 7. Timeline & Resources

### 7.1 Migration Timeline
```yaml
Week 1-2: Infrastructure Preparation
  - VM deployment and configuration
  - Network setup
  - Storage provisioning

Week 3-4: Data Replication
  - MirrorMaker2 setup
  - Replication validation
  - Performance testing

Week 5-6: Consumer Migration
  - Canary migration (10%)
  - Progressive migration (50%)
  - Critical migration (100%)

Week 7: Producer Migration
  - Dual-write implementation
  - Validation and testing

Week 8: Traffic Switchover
  - Load balancer configuration
  - Final validation
  - Green environment decommission
```

### 7.2 Resource Requirements
```yaml
Team Structure:
  - Project Manager: 1
  - Kafka Engineers: 3
  - VMware Engineers: 2
  - Network Engineers: 2
  - Monitoring Engineers: 2
  - QA Engineers: 2

Infrastructure:
  - 100+ new broker VMs
  - 7 KRaft controller VMs
  - Additional storage capacity
  - Network bandwidth increase
  - Monitoring infrastructure
```

---

## 8. Success Criteria

### 8.1 Technical Success Criteria
- Zero data loss during migration
- 99.99% availability maintained
- Performance metrics within SLA
- All consumer groups migrated successfully
- All producers migrated successfully

### 8.2 Business Success Criteria
- Zero business impact
- Improved system performance
- Enhanced monitoring capabilities
- Reduced operational overhead
- Future-proof architecture

---

## 9. Post-Migration Activities

### 9.1 Validation & Optimization
- Performance benchmarking
- Capacity planning review
- Monitoring fine-tuning
- Documentation updates

### 9.2 Green Environment Cleanup
- VM decommissioning
- Storage cleanup
- Network configuration cleanup
- Resource reallocation

---

## 10. Lessons Learned & Future Improvements

### 10.1 Key Learnings
- Blue-Green deployment reduces risk significantly
- Comprehensive testing is critical
- Monitoring and alerting are essential
- Team coordination is crucial

### 10.2 Future Improvements
- Automated migration tools
- Enhanced monitoring capabilities
- Improved disaster recovery procedures
- Regular capacity planning reviews
