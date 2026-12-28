package periodic

import (
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ExtraKeyPeriodic 是周期排行榜状态在配置文档 Extra（不透明字段）中的键名。
const ExtraKeyPeriodic = "periodic"

// SavedState 周期排行榜运行时状态的持久化形态，与逻辑活动的配置文档一同存储
// （引擎只把它当作不透明 Extra 字段原样透传，不解析其内容）。
type SavedState struct {
	CycleMinutes     int32 `bson:"cycleMinutes" json:"cycleMinutes"`
	BaseCycleMinutes int32 `bson:"baseCycleMinutes" json:"baseCycleMinutes"` // 初始周期，用于历史轮次时间窗口计算
	TotalOpenTime    int64 `bson:"totalOpenTime" json:"totalOpenTime"`
	TotalCloseTime   int64 `bson:"totalCloseTime" json:"totalCloseTime"`
	CurrentRound     int32 `bson:"currentRound" json:"currentRound"`
	RoundOpenTime    int64 `bson:"roundOpenTime" json:"roundOpenTime"`
	RoundCloseTime   int64 `bson:"roundCloseTime" json:"roundCloseTime"`
	LastCleanedRound int32 `bson:"lastCleanedRound" json:"lastCleanedRound"` // 已清理的历史轮次上限，避免每次启动全量遍历
}

// SavedStateFromExtra 从配置文档的 Extra 中读取周期状态。
// 既支持 MongoDB（bson inline 解码出的 map，数字为 int32/int64），
// 也支持广播（JSON 解码出的 map，数字为 float64）：统一走 JSON 中转。
func SavedStateFromExtra(extra map[string]any) (SavedState, bool) {
	if len(extra) == 0 {
		return SavedState{}, false
	}
	raw, ok := extra[ExtraKeyPeriodic]
	if !ok || raw == nil {
		return SavedState{}, false
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return SavedState{}, false
	}
	var s SavedState
	if err := json.Unmarshal(data, &s); err != nil {
		return SavedState{}, false
	}
	return s, true
}

// ToExtra 返回写入配置文档 Extra 的周期状态字段。
func (s SavedState) ToExtra() map[string]any {
	return map[string]any{ExtraKeyPeriodic: s}
}

// ExtraMonotonicFields 把持久化状态展开为 Extra 的点路径更新字段：
//   - currentRound / lastCleanedRound 为单调字段，用 $max（跨节点异步写乱序时不会回退）；
//   - 其余字段用 $set。
//
// 供 DAO.UpdateRankConfigExtraMonotonic 使用。MongoDB 里 ExtraKeyPeriodic 是内嵌文档，
// 点路径写入会合并到已有 periodic 子文档，而不是整对象覆盖。
func (s SavedState) ExtraMonotonicFields() (setFields map[string]any, maxFields map[string]int64) {
	p := ExtraKeyPeriodic + "."
	setFields = map[string]any{
		p + "cycleMinutes":     s.CycleMinutes,
		p + "baseCycleMinutes": s.BaseCycleMinutes,
		p + "totalOpenTime":    s.TotalOpenTime,
		p + "totalCloseTime":   s.TotalCloseTime,
		p + "roundOpenTime":    s.RoundOpenTime,
		p + "roundCloseTime":   s.RoundCloseTime,
	}
	maxFields = map[string]int64{
		p + "currentRound":     int64(s.CurrentRound),
		p + "lastCleanedRound": int64(s.LastCleanedRound),
	}
	return setFields, maxFields
}

// PeriodicState 周期排行榜的运行时状态，由 Handler 维护。
// 逻辑活动 (bizType+actID) 对应一个 PeriodicState；
// 每轮对应一个 engine.Service，内部 BizId 格式为 "{bizType}_{actID}_r{round}"。
//
// 并发规则：
//   - BizType/ActID/BaseCycleMinutes 创建后不可变，可直接读；
//     运行期会变化的时间字段（CycleMinutes/TotalOpenTime/TotalCloseTime/RoundOpenTime/
//     RoundCloseTime/lastCleanedRound）必须通过带锁访问器读写——tick goroutine 写、
//     RPC/广播 goroutine 读（S6）。
//   - currentRound 通过 atomic 保护。
type PeriodicState struct {
	mu               sync.RWMutex
	GameID           int32
	BizType          string
	ActID            int32
	CycleMinutes     int32
	BaseCycleMinutes int32 // 初始周期，历史轮次时间窗口计算用（周期变更后保持不变）
	TotalOpenTime    int64
	TotalCloseTime   int64

	currentRound     int32 // 仅通过 GetCurrentRound/setCurrentRound 访问
	RoundOpenTime    int64
	RoundCloseTime   int64
	lastCleanedRound int32 // 已清理的历史轮次上限，避免每次启动全量遍历
}

// SnapshotWindow 线程安全地返回当前轮的时间窗口与周期。
func (p *PeriodicState) SnapshotWindow() (cycleMinutes int32, roundOpen, roundClose int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.CycleMinutes, p.RoundOpenTime, p.RoundCloseTime
}

// GetCycleMinutes 线程安全地返回当前周期（分钟）。
func (p *PeriodicState) GetCycleMinutes() int32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.CycleMinutes
}

// GetTotalTimes 线程安全地返回活动总时间窗口。
func (p *PeriodicState) GetTotalTimes() (open, close int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.TotalOpenTime, p.TotalCloseTime
}

// GetRoundWindow 线程安全地返回当前轮的时间窗口。
func (p *PeriodicState) GetRoundWindow() (open, close int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.RoundOpenTime, p.RoundCloseTime
}

// setCycleMinutes 线程安全地设置周期。
func (p *PeriodicState) setCycleMinutes(v int32) {
	p.mu.Lock()
	p.CycleMinutes = v
	p.mu.Unlock()
}

// setRoundWindow 线程安全地设置当前轮时间窗口。
func (p *PeriodicState) setRoundWindow(open, close int64) {
	p.mu.Lock()
	p.RoundOpenTime = open
	p.RoundCloseTime = close
	p.mu.Unlock()
}

// GetLastCleanedRound 线程安全地返回已清理的历史轮次上限。
func (p *PeriodicState) GetLastCleanedRound() int32 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.lastCleanedRound
}

// ApplyTotalTimes 线程安全地更新活动总时间窗口（GM 修改配置时使用）。
// 只更新非 nil 的字段；当前轮已保存的窗口不回溯改写，后续轮次按新总时间截断。
func (p *PeriodicState) ApplyTotalTimes(openTime, closeTime, gameEndTime *int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if openTime != nil {
		p.TotalOpenTime = *openTime
	}
	end := (*int64)(nil)
	if closeTime != nil {
		end = closeTime
	} else if gameEndTime != nil {
		end = gameEndTime
	}
	if end != nil {
		p.TotalCloseTime = *end
	}
}

// setLastCleanedRound 线程安全地设置已清理的历史轮次上限。
func (p *PeriodicState) setLastCleanedRound(v int32) {
	p.mu.Lock()
	p.lastCleanedRound = v
	p.mu.Unlock()
}

// RoundInfo 轮次摘要。
type RoundInfo struct {
	Round     int32
	OpenTime  int64
	CloseTime int64
	Settled   bool
	Current   bool
}

// GetCurrentRound 线程安全地返回当前轮次号。
func (p *PeriodicState) GetCurrentRound() int32 {
	return atomic.LoadInt32(&p.currentRound)
}

// setCurrentRound 线程安全地设置当前轮次号（仅供 tick goroutine 调用）。
func (p *PeriodicState) setCurrentRound(r int32) {
	atomic.StoreInt32(&p.currentRound, r)
}

// IsRoundBizId 判断一个 BizId 是否为周期子轮次 BizId，格式 "{bizType}_{actID}_r{N}"。
func IsRoundBizId(bizId string) bool {
	for i := len(bizId) - 1; i >= 0; i-- {
		if bizId[i] == '_' {
			suffix := bizId[i+1:]
			if len(suffix) >= 2 && suffix[0] == 'r' {
				for _, ch := range suffix[1:] {
					if ch < '0' || ch > '9' {
						return false
					}
				}
				return true
			}
			return false
		}
	}
	return false
}

// ExtractRoundBizBase 从轮次 BizId（格式 "{bizType}_{actID}_r{N}"）中提取基础部分（"{bizType}_{actID}"）。
// 若 bizId 不符合轮次格式则返回 ("", false)。
func ExtractRoundBizBase(roundBizId string) (base string, ok bool) {
	for i := len(roundBizId) - 1; i >= 0; i-- {
		if roundBizId[i] == '_' {
			suffix := roundBizId[i+1:]
			if len(suffix) >= 2 && suffix[0] == 'r' {
				for _, ch := range suffix[1:] {
					if ch < '0' || ch > '9' {
						return "", false
					}
				}
				return roundBizId[:i], true
			}
			return "", false
		}
	}
	return "", false
}

// StateLogicalKey 返回该状态的 map 键。
func (p *PeriodicState) StateLogicalKey() string {
	return FormatLogicalKey(p.GameID, p.BizType, p.ActID)
}

// roundBizId 返回第 round 轮的 engine 内部 BizId（用于 Redis/MongoDB 键）。
func (p *PeriodicState) roundBizId(round int32) string {
	return FormatRoundBizId(p.GameID, p.BizType, p.ActID, round)
}

// currentBizId 返回当前轮的 engine 内部 BizId。
func (p *PeriodicState) currentBizId() string {
	return p.roundBizId(p.GetCurrentRound())
}

// computeRoundWindow 根据总开始时间和周期分钟数计算第 round 轮的时间窗口。
// 最后一轮的结束时间截断至 TotalCloseTime。
// CycleMinutes<=0 时退化为整体活动窗口（防御性保护）。
//
// 周期变更后的计算规则：
//   - 当前轮：直接返回保存的 RoundOpenTime/RoundCloseTime
//   - 未来轮次：从当前轮结束时间 RoundCloseTime 开始按新周期递增，避免周期变长后出现时间空白
//   - 历史轮次：用 BaseCycleMinutes（初始周期）计算，保证显示时间与实际运行时一致
func (p *PeriodicState) computeRoundWindow(round int32) (openTime, closeTime int64) {
	p.mu.RLock()
	cycleMinutes := p.CycleMinutes
	baseCycleMinutes := p.BaseCycleMinutes
	currentRound := p.GetCurrentRound()
	roundOpen, roundClose := p.RoundOpenTime, p.RoundCloseTime
	totalOpen, totalClose := p.TotalOpenTime, p.TotalCloseTime
	p.mu.RUnlock()
	if cycleMinutes <= 0 {
		return totalOpen, totalClose
	}

	// 当前轮：返回保存的实际窗口（最准确）
	if round == currentRound && roundOpen > 0 {
		return roundOpen, roundClose
	}

	// 未来轮次：从当前轮结束时间开始按新周期递增
	// 周期变更后 TotalOpenTime 不再是正确基准，必须用 RoundCloseTime 衔接
	if round > currentRound && roundClose > 0 {
		cycleDur := int64(cycleMinutes) * 60 * 1000
		offset := round - currentRound - 1
		openTime = roundClose + int64(offset)*cycleDur
		closeTime = openTime + cycleDur
		if closeTime > totalClose {
			closeTime = totalClose
		}
		return
	}

	// 历史轮次：用初始周期计算，避免周期变更后历史轮次显示时间漂移
	cycle := cycleMinutes
	if baseCycleMinutes > 0 && round < currentRound {
		cycle = baseCycleMinutes
	}
	cycleDur := int64(cycle) * 60 * 1000
	openTime = totalOpen + int64(round-1)*cycleDur
	closeTime = openTime + cycleDur
	if closeTime > totalClose {
		closeTime = totalClose
	}
	return
}

// computeRoundAt 返回时间点 now 所属的轮次（从 1 开始）。
// 按 (now - TotalOpenTime) / 周期时长 + 1 计算，并截断到活动有效轮次内。
func (p *PeriodicState) computeRoundAt(now int64) int32 {
	cycleMinutes := p.GetCycleMinutes()
	if cycleMinutes <= 0 {
		return 1
	}
	cycleDur := int64(cycleMinutes) * 60 * 1000
	totalOpen, _ := p.GetTotalTimes()
	if now <= totalOpen {
		return 1
	}
	round := int32((now-totalOpen)/cycleDur) + 1
	if max := p.maxRound(); round > max {
		return max
	}
	return round
}

// maxRound 返回该活动可容纳的最大轮次号。
func (p *PeriodicState) maxRound() int32 {
	cycleMinutes := p.GetCycleMinutes()
	if cycleMinutes <= 0 {
		return 1
	}
	totalOpen, totalClose := p.GetTotalTimes()
	span := totalClose - totalOpen
	if span <= 0 {
		return 1
	}
	cycleDur := int64(cycleMinutes) * 60 * 1000
	return int32((span-1)/cycleDur) + 1
}

// isRoundExpired 判断当前轮是否已到结束时间。
// 仅由 tick goroutine 调用，RoundCloseTime 无需 atomic 保护。
func (p *PeriodicState) isRoundExpired(now int64) bool {
	p.mu.RLock()
	roundClose := p.RoundCloseTime
	p.mu.RUnlock()
	return now >= roundClose
}

// isActivityFinished 判断整个活动有效期是否结束。
func (p *PeriodicState) isActivityFinished(now int64) bool {
	_, totalClose := p.GetTotalTimes()
	return now >= totalClose
}

// nextAdvanceRound 返回本轮过期后应推进到的目标轮次，而不是固定 currentRound+1。
//
// 轮次由墙钟时间唯一确定（computeRoundAt）：进程停机、tick 卡顿或时钟跳变后 state 可能
// 落后任意多轮（如服务停跑 12 天、15 分钟一轮 ⇒ 落后 1100+ 轮）。固定 +1 时轮号会以 tick
// 频率（1s）爬行十几分钟才追上墙钟，期间对外暴露的"当前轮"一直是早已结束的历史轮。
// 跳过的轮次从未注册过服务、没有任何数据，无需补结算，直接定位到 now 所在轮即可。
// 稳态下两者等价：本轮已过期（isRoundExpired）⇒ now 必落在下一轮或更后。
//
// 至少前进一轮是防御：computeRoundAt 会被 maxRound 截断，且恢复出来的历史 state 可能
// 与 Total*/CycleMinutes 不自洽（如运行中改过周期），此时目标轮可能不大于当前轮。
// 仅由 tick goroutine 调用。
func (p *PeriodicState) nextAdvanceRound(now int64) int32 {
	target := p.computeRoundAt(now)
	if cur := p.GetCurrentRound(); target <= cur {
		return cur + 1
	}
	return target
}

// advanceToRound 直接推进到指定轮次（可跨越多轮），更新 currentRound/RoundOpenTime/RoundCloseTime。
// 目标轮不大于当前轮时返回 false：轮次只增不减，回退会重开已结算轮次的计分窗口。
// 目标轮开始时间超出有效期时返回 false。
// 仅由 tick goroutine 调用；先写时间窗口，再原子更新 currentRound，
// 保证外部 goroutine 读到新 round 号时窗口已就绪。
func (p *PeriodicState) advanceToRound(round int32) bool {
	if round <= p.GetCurrentRound() {
		return false
	}
	open, close := p.computeRoundWindow(round)
	_, totalClose := p.GetTotalTimes()
	if open >= totalClose {
		return false
	}
	p.mu.Lock()
	p.RoundOpenTime = open
	p.RoundCloseTime = close
	p.mu.Unlock()
	p.setCurrentRound(round)
	return true
}

// AdvanceToRoundWindow 使用外部给定的当前轮窗口直接推进到指定轮次（多节点同步用：
// 推进节点已在 Redis meta 中写入准确的轮窗口，落后节点应使用同一窗口而非本地重算）。
// 目标轮不大于当前轮时返回 false；窗口非法时回退到 advanceToRound。
func (p *PeriodicState) AdvanceToRoundWindow(round int32, open, close int64) bool {
	if round <= p.GetCurrentRound() {
		return false
	}
	if open <= 0 || close <= open {
		return p.advanceToRound(round)
	}
	p.mu.Lock()
	p.RoundOpenTime = open
	p.RoundCloseTime = close
	p.mu.Unlock()
	p.setCurrentRound(round)
	return true
}

// ToSavedState 转换为用于持久化的结构。
func (p *PeriodicState) ToSavedState() SavedState {
	p.mu.RLock()
	cycleMinutes := p.CycleMinutes
	baseCycleMinutes := p.BaseCycleMinutes
	totalOpen := p.TotalOpenTime
	totalClose := p.TotalCloseTime
	roundOpen := p.RoundOpenTime
	roundClose := p.RoundCloseTime
	lastCleaned := p.lastCleanedRound
	p.mu.RUnlock()
	return SavedState{
		CycleMinutes:     cycleMinutes,
		BaseCycleMinutes: baseCycleMinutes,
		TotalOpenTime:    totalOpen,
		TotalCloseTime:   totalClose,
		CurrentRound:     p.GetCurrentRound(),
		RoundOpenTime:    roundOpen,
		RoundCloseTime:   roundClose,
		LastCleanedRound: lastCleaned,
	}
}

// StateFromSaved 从持久化结构和逻辑活动信息恢复 PeriodicState。
func StateFromSaved(gameId int32, bizType string, actID int32, s SavedState) *PeriodicState {
	p := &PeriodicState{
		GameID:           gameId,
		BizType:          bizType,
		ActID:            actID,
		CycleMinutes:     s.CycleMinutes,
		BaseCycleMinutes: s.BaseCycleMinutes,
		TotalOpenTime:    s.TotalOpenTime,
		TotalCloseTime:   s.TotalCloseTime,
		RoundOpenTime:    s.RoundOpenTime,
		RoundCloseTime:   s.RoundCloseTime,
		lastCleanedRound: s.LastCleanedRound,
	}
	p.currentRound = s.CurrentRound // 创建阶段未共享，直接赋值
	// 兼容旧数据：BaseCycleMinutes 缺失时退化为 CycleMinutes
	if p.BaseCycleMinutes == 0 {
		p.BaseCycleMinutes = p.CycleMinutes
	}
	return p
}

// NewPeriodicState 创建新的 PeriodicState（首次注册时使用）。
// 创建时直接按当前时间定位到所在轮次，而不是从第 1 轮开始逐步 tick 推进。
// cycleMinutes 必须 > 0，否则返回 error。
func NewPeriodicState(gameId int32, bizType string, actID int32, cycleMinutes int32, totalOpenTime, totalCloseTime int64) (*PeriodicState, error) {
	if cycleMinutes <= 0 {
		return nil, fmt.Errorf("periodic: cycleMinutes must be > 0, got %d", cycleMinutes)
	}
	p := &PeriodicState{
		GameID:           gameId,
		BizType:          bizType,
		ActID:            actID,
		CycleMinutes:     cycleMinutes,
		BaseCycleMinutes: cycleMinutes,
		TotalOpenTime:    totalOpenTime,
		TotalCloseTime:   totalCloseTime,
	}
	curRound := p.computeRoundAt(time.Now().UnixMilli())
	p.currentRound = curRound
	p.RoundOpenTime, p.RoundCloseTime = p.computeRoundWindow(curRound)
	return p, nil
}
