from sqlalchemy.ext.asyncio import AsyncAttrs, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, DateTime, Numeric, UniqueConstraint
from config import Config
from datetime import datetime

# 数据库连接串
DATABASE_URL = f"postgresql+asyncpg://{Config.PG_USER}:{Config.PG_PASSWORD}@{Config.PG_HOST}:{Config.PG_PORT}/{Config.PG_DATABASE}"

# 异步引擎 + 连接池（稳定长期跑）
engine = create_async_engine(
    DATABASE_URL,
    echo=False,
    pool_size=10,
    max_overflow=20,
    pool_recycle=3600,
    pool_pre_ping=True
)

# 异步会话工厂
AsyncSessionLocal = async_sessionmaker(engine, expire_on_commit=False)

# 基类
class Base(AsyncAttrs, DeclarativeBase):
    pass

# K线数据表
class KlineData(Base):
    __tablename__ = "kline_data"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    exchange: Mapped[str] = mapped_column(String(30), index=True)
    symbol: Mapped[str] = mapped_column(String(30), index=True)
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    open: Mapped[float] = mapped_column(Numeric(18,8))
    high: Mapped[float] = mapped_column(Numeric(18,8))
    low: Mapped[float] = mapped_column(Numeric(18,8))
    close: Mapped[float] = mapped_column(Numeric(18,8))
    change_percent: Mapped[float] = mapped_column(Numeric(10,2))
    timeframe: Mapped[str] = mapped_column(String(10))

    __table_args__ = (
        UniqueConstraint("exchange", "symbol", "timestamp", "timeframe", name="uix_kline_unique"),
    )

# 策略信号表（已修复 Float → Numeric）
class StrategySignal(Base):
    __tablename__ = "strategy_signals"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    exchange: Mapped[str] = mapped_column(String(30), index=True)
    symbol: Mapped[str] = mapped_column(String(30), index=True)
    strategy_name: Mapped[str] = mapped_column(String(50), index=True)
    price: Mapped[float] = mapped_column(Numeric(18,8))
    triggered_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=datetime.utcnow)

# 创建表（不会删旧表，只建不存在的）
async def create_tables():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    print("✅ 数据表已准备完成")

    # 📢 追加到 database.py 最底部

    class RealtimePrice(Base):
        __tablename__ = "realtime_price"

        id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
        exchange: Mapped[str] = mapped_column(String(30), index=True)
        symbol: Mapped[str] = mapped_column(String(30), index=True)
        # 使用 Numeric(18, 8) 确保完美支持所有小币种的精度
        price: Mapped[float] = mapped_column(Numeric(18, 8))
        # 记录精确到秒的带时区时间戳
        timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)