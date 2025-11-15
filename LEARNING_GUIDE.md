# 🎓 Kuke-Board 프로젝트 학습 가이드

> 이 문서는 Spring Boot + Java 21 기반 마이크로서비스 아키텍처 프로젝트에서 배울 수 있는 개념과 패턴을 정리한 학습 가이드입니다.

---

## 📋 목차

- [프로젝트 개요](#프로젝트-개요)
- [이미 학습한 개념](#이미-학습한-개념)
- [학습 가능한 개념 목록](#학습-가능한-개념-목록)
- [학습 우선순위 추천](#학습-우선순위-추천)
- [상세 학습 가이드](#상세-학습-가이드)

---

## 🎯 프로젝트 개요

### 기술 스택
- **언어**: Java 21
- **프레임워크**: Spring Boot 3.x
- **빌드 도구**: Gradle (Multi-Module)
- **데이터베이스**: MySQL
- **캐시**: Redis
- **메시지 큐**: Kafka
- **ORM**: Spring Data JPA

### 아키텍처 특징
- **마이크로서비스 아키텍처** (Microservices Architecture)
- **CQRS** (Command Query Responsibility Segregation)
- **이벤트 기반 아키텍처** (Event-Driven Architecture)
- **Transactional Outbox Pattern**

### 서비스 구성
1. **Article Service** - 게시글 작성/수정/삭제 (Command)
2. **Article-Read Service** - 게시글 조회 (Query)
3. **Comment Service** - 댓글 관리
4. **Like Service** - 좋아요 관리
5. **View Service** - 조회수 관리
6. **Hot-Article Service** - 인기 게시글 랭킹

---

## ✅ 이미 학습한 개념

1. ✅ **CQRS (Command Query Responsibility Segregation)**
   - Article Service (쓰기) vs Article-Read Service (읽기) 분리
   - 위치: `/service/article/`, `/service/article-read/`

2. ✅ **분산락 (Distributed Lock)**
   - Redis SETNX를 이용한 중복 조회 방지
   - 위치: `/service/view/repository/ArticleViewDistributedLockRepository.java`

3. ✅ **Redis MGET (배치 조회)**
   - 여러 키를 한 번에 조회하여 네트워크 왕복 최소화
   - 위치: `/service/article-read/repository/ArticleQueryModelRepository.java`

4. ✅ **Stream API (함수형 프로그래밍)**
   - `.stream().map().filter().toList()` 패턴
   - 위치: 프로젝트 전반

---

## 📚 학습 가능한 개념 목록

### 🔥 1. Transactional Outbox Pattern (매우 중요!)

**위치**: `/common/outbox-message-relay/`

**핵심 개념**:
- **문제**: DB 트랜잭션과 Kafka 메시지 발행의 원자성 보장이 어려움
- **해결**: DB에 `outbox` 테이블을 만들어 이벤트를 먼저 저장하고, 트랜잭션 커밋 후 Kafka로 발행
- **실패 처리**: 발행 실패 시 스케줄러가 10초마다 재시도

**주요 파일**:
```
/common/outbox-message-relay/src/main/java/kuke/board/common/outboxmessagerelay/
├── Outbox.java                    # Outbox 엔티티
├── OutboxEventPublisher.java      # 이벤트 발행 인터페이스
├── MessageRelay.java              # 실제 Kafka 발행 로직
└── MessageRelayCoordinator.java   # 샤드 할당 조정
```

**학습 포인트**:
- `@TransactionalEventListener` - Spring의 트랜잭션 이벤트 리스너
- `TransactionPhase.BEFORE_COMMIT` vs `AFTER_COMMIT`
- `@Scheduled` - 스프링 스케줄링
- `@Async` - 비동기 처리

**코드 예시**:
```java
@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
public void createOutbox(OutboxEvent outboxEvent) {
    // 트랜잭션 커밋 전에 outbox 테이블에 저장
    outboxRepository.save(outboxEvent.getOutbox());
}

@Async
@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
public void publishEvent(OutboxEvent outboxEvent) {
    // 트랜잭션 커밋 후 Kafka로 발행
    publishEvent(outboxEvent.getOutbox());
}
```

---

### 🆔 2. Snowflake ID 생성 알고리즘

**위치**: `/common/snowflake/Snowflake.java`

**핵심 개념**:
- Twitter에서 만든 **분산 시스템에서 유니크 ID 생성 알고리즘**
- 64비트 구조:
  - **41비트**: 타임스탬프 (밀리초) - 약 69년 사용 가능
  - **10비트**: 노드 ID - 최대 1024개 서버
  - **12비트**: 시퀀스 번호 - 밀리초당 4096개 ID 생성

**장점**:
- DB 없이 ID 생성 가능 (성능 향상)
- 시간순 정렬 가능 (타임스탬프 포함)
- 분산 환경에서 충돌 없음

**학습 포인트**:
- 비트 연산 (`<<`, `|`, `&`)
- `synchronized` - 동기화
- 분산 시스템 ID 전략 (UUID vs Snowflake vs ULID)

**코드 예시**:
```java
public synchronized long nextId() {
    long currentTimeMillis = System.currentTimeMillis();
    
    if (currentTimeMillis == lastTimeMillis) {
        sequence = (sequence + 1) & maxSequence;
        if (sequence == 0) {
            currentTimeMillis = waitNextMillis(currentTimeMillis);
        }
    } else {
        sequence = 0;
    }
    
    lastTimeMillis = currentTimeMillis;
    
    return ((currentTimeMillis - startTimeMillis) << (NODE_ID_BITS + SEQUENCE_BITS))
        | (nodeId << SEQUENCE_BITS)
        | sequence;
}
```

---

### 🌲 3. Materialized Path Pattern (계층 구조)

**위치**: `/service/comment/entity/CommentPath.java`

**핵심 개념**:
- **대댓글(중첩 댓글) 구조**를 효율적으로 저장/조회하는 패턴
- Path를 문자열로 저장:
  - `"00000"` - 루트 댓글
  - `"0000000001"` - 첫 번째 대댓글
  - `"0000000001zzzzz"` - 대댓글의 대댓글

**장점**:
- 특정 댓글의 모든 자손을 `LIKE 'path%'` 쿼리로 한 번에 조회
- 부모 찾기도 간단 (path 자르기)
- 깊이 계산 용이

**학습 포인트**:
- 계층 구조 DB 설계 패턴 (Materialized Path, Nested Set, Closure Table)
- Base62 인코딩 (0-9, A-Z, a-z)
- `@Embeddable` - JPA 임베디드 타입

**코드 예시**:
```java
public CommentPath createChildCommentPath(String descendantsTopPath) {
    if (descendantsTopPath == null) {
        return CommentPath.create(path + MIN_CHUNK);  // "00000"
    }
    String childrenTopPath = findChildrenTopPath(descendantsTopPath);
    return CommentPath.create(increase(childrenTopPath));  // 다음 경로 생성
}
```

---

### ⚡ 4. Event-Driven Architecture (이벤트 기반 아키텍처)

**위치**: `/common/event/`, Kafka 사용

**핵심 개념**:
- 마이크로서비스 간 **느슨한 결합(Loose Coupling)**
- 서비스는 이벤트를 발행하고, 관심 있는 서비스가 구독
- **비동기 통신**으로 서비스 간 의존성 최소화

**이벤트 흐름 예시**:
```
1. Article Service: ArticleCreatedEvent 발행
   ↓
2. Kafka Topic: article-events
   ↓
3. 구독자들:
   - Article-Read Service → 캐시 업데이트
   - Hot-Article Service → 점수 계산
   - View Service → 조회수 초기화
```

**주요 이벤트**:
- `ArticleCreatedEvent` - 게시글 생성
- `ArticleUpdatedEvent` - 게시글 수정
- `ArticleDeletedEvent` - 게시글 삭제
- `ArticleLikedEvent` - 좋아요
- `ArticleViewedEvent` - 조회
- `CommentCreatedEvent` - 댓글 생성

**학습 포인트**:
- Kafka 기본 개념 (Topic, Producer, Consumer, Partition)
- 이벤트 소싱 vs 이벤트 기반 통신
- 최종 일관성 (Eventual Consistency)
- 멱등성 (Idempotency) 보장

**코드 예시**:
```java
// 이벤트 발행
public void create(ArticleCreateRequest request) {
    Article article = articleRepository.save(Article.create(...));
    outboxEventPublisher.publish(
        EventType.ARTICLE_CREATED,
        ArticleCreatedEventPayload.from(article),
        article.getArticleId()
    );
}

// 이벤트 구독
@KafkaListener(topics = "article-events")
public void handleEvent(String message) {
    Event<EventPayload> event = Event.fromJson(message);
    articleReadService.handleEvent(event);
}
```

---

### 💾 5. Redis 캐싱 전략

**위치**: `/service/article-read/cache/OptimizedCache.java`

**핵심 개념**:
- **Cache-Aside Pattern**: 캐시 미스 시 DB 조회 후 캐시 저장
- **TTL (Time To Live)**: 캐시 만료 시간 관리
- **캐시 워밍**: 이벤트 기반으로 캐시 미리 채우기

**캐싱 전략**:
1. **읽기 시도**: Redis에서 먼저 조회
2. **캐시 미스**: 다른 서비스에서 HTTP로 조회
3. **캐시 저장**: Redis에 저장 (TTL 설정)
4. **이벤트 기반 갱신**: 데이터 변경 시 캐시 업데이트

**학습 포인트**:
- `@JsonIgnore` - Jackson 직렬화 제외
- 캐시 만료 전략 (시간 기반, LRU, LFU)
- 캐시 일관성 문제 해결
- Write-Through vs Write-Behind

**코드 예시**:
```java
@Getter
public class OptimizedCache {
    private String data;
    private LocalDateTime expiredAt;

    public static OptimizedCache of(Object data, Duration ttl) {
        OptimizedCache cache = new OptimizedCache();
        cache.data = DataSerializer.serialize(data);
        cache.expiredAt = LocalDateTime.now().plus(ttl);
        return cache;
    }

    @JsonIgnore
    public boolean isExpired() {
        return LocalDateTime.now().isAfter(expiredAt);
    }
}
```

---

### 📊 6. Redis Sorted Set (Hot Article Ranking)

**위치**: `/service/hot-article/repository/HotArticleListRepository.java`

**핵심 개념**:
- **Sorted Set (ZSET)**: 점수(score)로 정렬된 집합
- **사용 예시**: 인기 게시글 랭킹 (좋아요 + 댓글 + 조회수 기반 점수)

**주요 명령어**:
- `ZADD` - 멤버 추가/업데이트
- `ZREVRANGE` - 점수 높은 순으로 조회
- `ZREMRANGE` - 범위 삭제 (상위 N개만 유지)

**점수 계산 공식**:
```
score = (좋아요 * 10) + (댓글 * 5) + (조회수 * 1)
```

**학습 포인트**:
- `opsForZSet()` - Spring Data Redis의 Sorted Set 연산
- 실시간 랭킹 시스템 구현
- 리더보드 (Leaderboard) 패턴

**코드 예시**:
```java
public void add(Long articleId, LocalDateTime time, Long score, Long limit, Duration ttl) {
    redisTemplate.executePipelined((RedisCallback<?>) action -> {
        StringRedisConnection conn = (StringRedisConnection) action;
        String key = generateKey(time);
        conn.zAdd(key, score, String.valueOf(articleId));      // 점수로 추가
        conn.zRemRange(key, 0, -limit - 1);                    // 상위 N개만 유지
        conn.expire(key, ttl.toSeconds());                     // TTL 설정
        return null;
    });
}

public List<Long> readAll(String dateStr) {
    return redisTemplate.opsForZSet()
        .reverseRangeWithScores(generateKey(dateStr), 0, -1)  // 점수 높은 순
        .stream()
        .map(ZSetOperations.TypedTuple::getValue)
        .map(Long::valueOf)
        .toList();
}
```

---

### 🔄 7. Redis Pipeline

**위치**: `HotArticleListRepository.java` - `add()` 메서드

**핵심 개념**:
- **문제**: Redis 명령을 하나씩 보내면 네트워크 왕복(RTT)이 많아져 느림
- **해결**: 여러 명령을 모아서 한 번에 보냄

**성능 비교**:
```
일반 방식:
ZADD key1 score1 member1  → 왕복 1
ZREMRANGE key1 0 -101     → 왕복 2
EXPIRE key1 86400         → 왕복 3
총 3번 왕복

Pipeline 방식:
ZADD + ZREMRANGE + EXPIRE → 왕복 1
총 1번 왕복 (3배 빠름!)
```

**MGET과의 차이**:
- **MGET**: 읽기 전용 배치 (GET 여러 개)
- **Pipeline**: 쓰기/읽기 모두 가능한 배치 (모든 명령어)

**학습 포인트**:
- `executePipelined` - Spring Data Redis의 파이프라인
- 네트워크 최적화 기법
- 트랜잭션 vs 파이프라인

---

### 🏗️ 8. JPA Entity 설계 패턴

**위치**: `/service/*/entity/*.java`

**핵심 개념**:
- **정적 팩토리 메서드**: `create()` - 생성 로직을 명확히
- **불변성**: Setter 없이 `@Getter`만 사용
- **Protected 생성자**: JPA용 기본 생성자
- **도메인 로직**: 엔티티 내부에 비즈니스 로직 포함

**설계 원칙**:
```java
@Entity
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)  // JPA용
public class Comment {
    @Id
    private Long commentId;
    private String content;
    private Boolean deleted;
    
    // 정적 팩토리 메서드
    public static Comment create(Long commentId, String content, ...) {
        Comment comment = new Comment();
        comment.commentId = commentId;
        comment.content = content;
        comment.deleted = false;
        return comment;
    }
    
    // 도메인 로직
    public void delete() {
        this.deleted = true;
    }
    
    public boolean isRoot() {
        return parentCommentId.equals(commentId);
    }
}
```

**학습 포인트**:
- DDD (Domain-Driven Design) 기본
- 엔티티 vs DTO 구분
- `@Embeddable` 활용 (값 객체)
- 연관관계 매핑 (OneToMany, ManyToOne)

---

### 🔌 9. HTTP Client 패턴 (마이크로서비스 통신)

**위치**: `/service/article-read/client/*.java`

**핵심 개념**:
- **RestClient**: Spring 6의 새로운 HTTP 클라이언트 (RestTemplate 대체)
- **동기 통신**: 즉시 응답이 필요한 경우 사용
- **예외 처리**: 서비스 장애 시 기본값 반환 (Fallback)

**통신 패턴**:
```
Article-Read Service
    ↓ HTTP GET
Article Service (게시글 정보)
    ↓ HTTP GET
Comment Service (댓글 수)
    ↓ HTTP GET
Like Service (좋아요 수)
    ↓ HTTP GET
View Service (조회수)
    ↓
결과 조합 후 반환
```

**학습 포인트**:
- `@PostConstruct` - Bean 초기화 후 실행
- `@Value` - application.yml의 설정값 주입
- Circuit Breaker 패턴 (Resilience4j)
- 서비스 디스커버리 (Eureka, Consul)
- API Gateway 패턴

**코드 예시**:
```java
@Component
@RequiredArgsConstructor
public class ViewClient {
    private RestClient restClient;
    
    @Value("${endpoints.kuke-board-view-service.url}")
    private String viewServiceUrl;
    
    @PostConstruct
    public void initRestClient() {
        restClient = RestClient.create(viewServiceUrl);
    }
    
    public long count(Long articleId) {
        try {
            return restClient.get()
                .uri("/v1/article-views/articles/{articleId}/count", articleId)
                .retrieve()
                .body(Long.class);
        } catch (Exception e) {
            log.error("Failed to get view count", e);
            return 0;  // Fallback
        }
    }
}
```

---

### 🎯 10. Custom Annotation (AOP)

**위치**: `/service/article-read/cache/OptimizedCacheable.java`

**핵심 개념**:
- **AOP (Aspect-Oriented Programming)**: 횡단 관심사 분리
- **@Around**: 메서드 실행 전/후 로직 추가
- **사용 예시**: 캐싱, 로깅, 트랜잭션, 권한 체크

**커스텀 어노테이션 정의**:
```java
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface OptimizedCacheable {
    String type();
    long ttlSeconds();
}
```

**AOP 구현**:
```java
@Aspect
@Component
public class OptimizedCacheAspect {
    @Around("@annotation(OptimizedCacheable)")
    public Object around(ProceedingJoinPoint joinPoint) throws Throwable {
        OptimizedCacheable cacheable = findAnnotation(joinPoint);
        
        // 캐시 확인
        Object cached = cache.get(cacheable.type(), joinPoint.getArgs());
        if (cached != null) {
            return cached;
        }
        
        // 원본 메서드 실행
        Object result = joinPoint.proceed();
        
        // 캐시 저장
        cache.put(cacheable.type(), joinPoint.getArgs(), result, cacheable.ttlSeconds());
        return result;
    }
}
```

**사용 예시**:
```java
@OptimizedCacheable(type = "articleViewCount", ttlSeconds = 1)
public long count(Long articleId) {
    return restClient.get()
        .uri("/v1/article-views/articles/{articleId}/count", articleId)
        .retrieve()
        .body(Long.class);
}
```

**학습 포인트**:
- 커스텀 어노테이션 만들기
- AOP 기본 개념 (Aspect, Advice, Pointcut, JoinPoint)
- 리플렉션 (Reflection)
- 프록시 패턴

---

### 📦 11. Gradle Multi-Module 프로젝트

**위치**: `settings.gradle`, `build.gradle`

**모듈 구조**:
```
kuke-board/
├── common/                    # 공통 모듈
│   ├── event/                # 이벤트 정의
│   ├── outbox-message-relay/ # Outbox 패턴
│   ├── snowflake/            # ID 생성기
│   └── data-serializer/      # 직렬화 유틸
└── service/                   # 마이크로서비스
    ├── article/              # 게시글 쓰기
    ├── article-read/         # 게시글 읽기
    ├── comment/              # 댓글
    ├── like/                 # 좋아요
    ├── view/                 # 조회수
    └── hot-article/          # 인기 게시글
```

**장점**:
- 코드 재사용 (common 모듈)
- 의존성 관리 통일
- 모듈 간 의존성 명확화
- 독립적인 빌드/배포 가능

**학습 포인트**:
- Gradle 멀티 모듈 설정
- 의존성 관리 (implementation, api, compileOnly)
- 빌드 최적화
- 모노레포 vs 폴리레포

---

### 🗄️ 12. DB 스키마 설계

**위치**: `/service/*/src/main/resources/db/rdb-schema.sql`

**인덱스 설계 예시**:
```sql
-- 복합 인덱스: 게시판별 최신 게시글 조회 최적화
CREATE INDEX idx_board_id_article_id ON article(board_id ASC, article_id DESC);

-- Outbox 패턴용 인덱스: 샤드별 미발행 이벤트 조회
CREATE INDEX idx_shard_key_created_at ON outbox(shard_key ASC, created_at ASC);
```

**학습 포인트**:
- 인덱스 설계 전략 (B-Tree, Hash, Full-Text)
- 복합 인덱스 순서 결정
- 커버링 인덱스
- 정규화 vs 비정규화
- DB 마이그레이션 도구 (Flyway, Liquibase)

---

### ⚙️ 13. Spring Configuration

**위치**: `/service/*/src/main/resources/application.yml`

**주요 설정**:
```yaml
server:
  port: 9005

spring:
  application:
    name: kuke-board-article-read-service
  
  data:
    redis:
      host: 127.0.0.1
      port: 6379
  
  kafka:
    bootstrap-servers: localhost:9092
    consumer:
      group-id: kuke-board-article-read-service
      enable-auto-commit: false  # 수동 커밋 (메시지 처리 보장)

endpoints:
  kuke-board-article-service:
    url: http://127.0.0.1:9000
  kuke-board-comment-service:
    url: http://127.0.0.1:9001
```

**Kafka Consumer 설정**:
- `group-id`: 컨슈머 그룹 (같은 그룹은 메시지 분산 처리)
- `enable-auto-commit: false`: 수동 커밋 (메시지 처리 보장)

**학습 포인트**:
- Spring Boot 설정 관리
- 프로파일 (dev, prod, test)
- 외부 설정 (환경 변수, ConfigMap, Secrets)
- `@ConfigurationProperties` 활용

---

### 🧪 14. 테스트 코드

**위치**: `/service/*/src/test/java/**/*Test.java`

**테스트 종류**:
1. **단위 테스트**: 개별 메서드/클래스 테스트
2. **통합 테스트**: 여러 컴포넌트 함께 테스트
3. **API 테스트**: 실제 HTTP 요청으로 테스트

**API 테스트 예시**:
```java
@Test
void createTest() {
    ArticleResponse response = restClient.post()
        .uri("/v1/articles")
        .body(new ArticleCreateRequest("제목", "내용", 1L, 1L))
        .retrieve()
        .body(ArticleResponse.class);
    
    assertNotNull(response.getArticleId());
}

@Test
void readTest() {
    ArticleResponse response = restClient.get()
        .uri("/v1/articles/{articleId}", 12345L)
        .retrieve()
        .body(ArticleResponse.class);
    
    assertEquals("제목", response.getTitle());
}
```

**학습 포인트**:
- JUnit 5 (`@Test`, `@BeforeEach`, `@AfterEach`)
- `@SpringBootTest` - 전체 컨텍스트 로드
- `@WebMvcTest` - 컨트롤러 레이어만 테스트
- Mockito - 모킹 (가짜 객체)
- Testcontainers - 실제 DB/Redis/Kafka 컨테이너로 테스트
- AssertJ - 유창한 단언문

---

## 🎯 학습 우선순위 추천

### 🔥 필수 (Spring/Java 기본)
1. ✅ **Stream API** - 함수형 프로그래밍 기본
2. **JPA Entity 설계** - 도메인 모델링 기본
3. **Lombok** - 보일러플레이트 제거
4. **Spring Configuration** - application.yml, Bean 설정

### ⭐ 중요 (마이크로서비스 핵심)
5. ✅ **CQRS** - 읽기/쓰기 분리
6. **Event-Driven Architecture** - 마이크로서비스 통신의 핵심
7. **Transactional Outbox Pattern** - 이벤트 발행의 신뢰성
8. **HTTP Client** - 서비스 간 동기 통신

### 🚀 고급 (성능/확장성)
9. ✅ **분산락** - 동시성 제어
10. ✅ **Redis MGET** - 배치 조회 최적화
11. **Redis Pipeline** - 배치 쓰기 최적화
12. **Redis Sorted Set** - 랭킹 시스템
13. **Snowflake ID** - 분산 ID 생성

### 🎯 심화 (아키텍처 패턴)
14. **AOP** - 횡단 관심사 분리
15. **Materialized Path** - 계층 구조 설계
16. **Gradle Multi-Module** - 프로젝트 구조

---

## 📖 상세 학습 가이드

### 추천 학습 순서

#### 1단계: 기본기 다지기 (1-2주)
- [ ] Stream API 완전 정복
- [ ] JPA Entity 설계 패턴
- [ ] Lombok 활용법
- [ ] Spring Boot 기본 설정

#### 2단계: 마이크로서비스 이해 (2-3주)
- [ ] CQRS 패턴 깊이 이해
- [ ] Event-Driven Architecture
- [ ] Transactional Outbox Pattern
- [ ] 서비스 간 통신 (HTTP, Kafka)

#### 3단계: 성능 최적화 (2주)
- [ ] Redis 캐싱 전략
- [ ] 분산락 구현
- [ ] Redis Pipeline & MGET
- [ ] Redis Sorted Set 활용

#### 4단계: 고급 패턴 (2주)
- [ ] AOP와 커스텀 어노테이션
- [ ] Snowflake ID 생성
- [ ] Materialized Path 패턴
- [ ] 테스트 코드 작성

---

## 💡 실습 아이디어

### 초급
1. 새로운 엔티티 추가 (예: Board)
2. 간단한 CRUD API 만들기
3. Redis 캐싱 적용해보기

### 중급
4. 새로운 마이크로서비스 추가
5. 이벤트 기반 통신 구현
6. 분산락으로 동시성 제어

### 고급
7. Transactional Outbox 패턴 직접 구현
8. 커스텀 AOP 어노테이션 만들기
9. 성능 테스트 및 최적화

---

## 📚 참고 자료

### 공식 문서
- [Spring Boot Documentation](https://spring.io/projects/spring-boot)
- [Spring Data Redis](https://spring.io/projects/spring-data-redis)
- [Apache Kafka](https://kafka.apache.org/documentation/)

### 추천 도서
- "마이크로서비스 패턴" - 크리스 리처드슨
- "도메인 주도 설계" - 에릭 에반스
- "Effective Java" - 조슈아 블로크

### 온라인 강의
- 인프런: "스프링 부트와 JPA 활용"
- Udemy: "Microservices with Spring Boot and Spring Cloud"

---

## 🤔 자주 묻는 질문 (FAQ)

### Q1. CQRS를 왜 사용하나요?
**A**: 읽기와 쓰기의 요구사항이 다르기 때문입니다.
- **쓰기**: 트랜잭션, 일관성, 검증이 중요
- **읽기**: 성능, 캐싱, 조인 최적화가 중요
- 각각 독립적으로 최적화하고 확장할 수 있습니다.

### Q2. Transactional Outbox 패턴은 언제 사용하나요?
**A**: DB 트랜잭션과 메시지 발행의 원자성을 보장해야 할 때 사용합니다.
- 예: 주문 생성 + 주문 생성 이벤트 발행
- DB는 커밋됐는데 Kafka 발행이 실패하면 데이터 불일치 발생
- Outbox 패턴으로 이 문제를 해결합니다.

### Q3. Redis 분산락 vs Redisson의 차이는?
**A**: 
- **Redis SETNX (이 프로젝트)**: 간단하지만 단일 Redis 인스턴스용
- **Redisson**: Redlock 알고리즘 지원, 클러스터 환경에서 더 안전
- 조회수 같은 비즈니스 크리티컬하지 않은 경우 SETNX로 충분합니다.

### Q4. 마이크로서비스에서 조인 쿼리는 어떻게 하나요?
**A**: 
1. **Application Level Join**: 각 서비스에서 데이터를 가져와 애플리케이션에서 조합
2. **CQRS + 이벤트**: 읽기 전용 DB에 미리 조인된 데이터 저장
3. **Data Warehouse**: 분석용 데이터는 별도 DW에 통합

### Q5. Kafka Consumer의 `enable-auto-commit: false`는 왜 사용하나요?
**A**: 메시지 처리 보장을 위해서입니다.
- **auto-commit: true**: 메시지를 읽자마자 커밋 → 처리 실패 시 메시지 유실
- **auto-commit: false**: 처리 완료 후 수동 커밋 → 처리 보장

---

## 🎓 마무리

이 프로젝트는 **실무에서 사용되는 거의 모든 마이크로서비스 패턴**을 포함하고 있습니다.

### 핵심 학습 포인트
1. **마이크로서비스 아키텍처**: 서비스 분리, 통신, 데이터 관리
2. **이벤트 기반 설계**: 느슨한 결합, 확장성
3. **성능 최적화**: 캐싱, 배치 처리, 인덱싱
4. **안정성**: 분산락, Outbox 패턴, 예외 처리

### 다음 단계
- 각 패턴을 직접 구현해보세요
- 성능 테스트를 해보세요
- 새로운 기능을 추가해보세요
- 코드를 리팩토링해보세요

**Happy Learning! 🚀**

---

*작성일: 2025-11-15*
*버전: 1.0*

