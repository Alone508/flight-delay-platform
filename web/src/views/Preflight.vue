<template>
  <section class="card preflight">
    <div class="page-head">
      <h3>起飞前预警 · 到达延误 ≥ 15 分钟</h3>
      <span v-if="data.run_id && (!day || run)" class="muted">{{ data.run_id === 'live' ? '实时接入' : '回放 ' + (data.run_id || '').slice(0, 8) }} · {{ run ? '批次快照' : '每 3 秒刷新' }}</span>
    </div>
    <div v-if="!compact" class="row">
      <input type="date" v-model="day" aria-label="按计划日期查找批次" @change="resetRun" />
      <label>预测批次
        <select v-model="run" @change="selectRun">
          <option value="">跟随大屏</option>
          <option v-for="r in filteredRuns" :key="r.run_id" :value="r.run_id">
            {{ r.first_day }}{{ r.first_day === r.last_day ? '' : ' 至 ' + r.last_day }} · {{ r.run_id.slice(0, 8) }} · {{ r.flights }} 架
          </option>
        </select>
      </label>
      <button class="btn" @click="reload">刷新批次</button>
      <span class="muted">{{ runsError || (filteredRuns.length ? '' : '暂无匹配批次') }}</span>
    </div>
    <div v-if="day && !run" class="empty">该日期没有可展示的批次，请调整日期或清空日期跟随大屏。</div>
    <div v-else-if="error" class="empty">{{ error }} <button class="btn" @click="refresh(true)">重试</button></div>
    <div v-else-if="!data.upcoming" class="empty">正在读取预测…</div>
    <template v-else-if="data.upcoming">
      <div v-if="!compact" class="monitor">
        <div class="page-head">
          <h3>模型监控</h3>
          <span v-if="data.retraining" :class="{ problem: data.retraining.status === 'FAILED' }">
            自动重训 · {{ jobs[data.retraining.status] || '未知' }} {{ data.retraining.active }}
            <small v-if="data.retraining.started">{{ new Date(data.retraining.started).toLocaleString() }}</small>
          </span>
        </div>
        <p v-if="!data.health?.length" class="muted">等待及时评分和有效到达结果，暂不判断模型表现。</p>
        <template v-else>
          <table class="table">
            <thead><tr><th>模型</th><th>提前量</th><th>状态</th><th>近期样本</th><th>召回率</th><th>校准误差</th><th>Brier</th><th>上个窗口</th></tr></thead>
            <tbody><tr v-for="h in data.health" :key="h.model_version + h.horizon">
              <td>{{ h.model_version }}</td><td>{{ h.horizon }} 分钟</td>
              <td :class="{ problem: h.health === 'WARN' }">{{ healthText(h) }}</td>
              <td>{{ h.n }}</td><td>{{ percent(h.sensitivity) }}</td><td>{{ percent(h.ece) }}</td>
              <td>{{ decimal(h.brier) }}</td><td>{{ decimal(h.previous_brier) }}</td>
            </tr></tbody>
          </table>
          <p class="muted">每个提前量取最近 1,000 条有效结果。样本不足 200 条或无延误时不判断。召回率低于 60%、校准误差超过 5% 或 Brier 较上一完整窗口上升超过 0.02 时提示复核。</p>
        </template>
      </div>
      <p v-if="!data.upcoming.length" class="muted">当前没有待起飞的预测。{{ data.run_id === 'live' ? '等待计划事件或预测回放。' : '' }}</p>
      <template v-else>
        <p>待起飞 {{ data.upcoming[0].active_count }} 架 · 关注 {{ data.upcoming[0].watch_count }} 架 · 预警 {{ data.upcoming[0].alert_count }} 架（含高风险 {{ data.upcoming[0].critical_count }} 架） · 按风险等级展示前 {{ compact ? 5 : 30 }} 架</p>
        <table class="table">
          <thead><tr><th>航班</th><th>航线</th><th>计划起飞（当地）</th><th>评分提前量</th><th>风险分</th><th>预警</th><th>变化</th><th v-if="!compact">主要影响因素</th></tr></thead>
          <tbody><tr v-for="f in data.upcoming.slice(0, compact ? 5 : 30)" :key="f.seq">
            <td>{{ f.airline }}{{ f.fl_number }}</td><td>{{ f.origin }} → {{ f.dest }}</td>
            <td>{{ f.scheduled_time.replace('T',' ') }}</td><td>{{ Number(f.minutes_ahead).toFixed(1) }} 分钟</td>
            <td :title="rawTitle(f)">{{ scores(f) }}</td><td><span :class="['tag', f.risk]">{{ levels[f.risk] }}</span></td><td>{{ changes[f.transition_type] }}</td>
            <td v-if="!compact"><details v-if="f.explanation"><summary>{{ factors(f)[0] || '影响较小' }}</summary><div v-for="a in factors(f).slice(1)" :key="a">{{ a }}</div></details><span v-else>—</span></td>
          </tr></tbody>
        </table>
      </template>
      <router-link v-if="compact" to="/prediction">查看预测效果与实际到达结果 →</router-link>
      <template v-else-if="data.metrics.length">
        <p class="muted">影响因素按单组替换前后的风险差排序，单位为百分点。正值表示相对参考状态风险更高。各项不能相加，也不代表实际延误原因。</p>
        <template v-if="data.flights?.length">
          <h3>航班预警追踪</h3>
          <p class="muted">同一模型下每架航班只计一次。任一时点及时预警即计入，解除后仍保留首次预警。关注不计入预警。变化统计要求两次评分均及时。</p>
          <table class="table">
            <thead><tr><th>版本</th><th>已评估</th><th>命中</th><th>误报</th><th>漏报</th><th>首次预警平均提前</th><th>高风险精确率</th><th>新增</th><th>持续</th><th>解除</th></tr></thead>
            <tbody><tr v-for="m in data.flights" :key="m.model_version">
              <td>{{ m.model_version }}</td><td>{{ m.evaluated }}</td><td>{{ m.hits }}</td>
              <td>{{ m.false_alarms }}</td><td>{{ m.misses }}</td>
              <td>{{ m.avg_first_lead == null ? '—' : Number(m.avg_first_lead).toFixed(1) + ' 分钟' }}</td>
              <td>{{ ratio(m.critical_hits, m.critical_evaluated) }}</td>
              <td>{{ m.new_count }}</td><td>{{ m.persistent_count }}</td><td>{{ m.cleared_count }}</td>
            </tr></tbody>
          </table>
        </template>
        <h3>按预测时点评估</h3>
        <p class="muted">精确率和召回率只统计及时评分且有有效结果的航班。取消、备降及缺少到达时间的航班不参与评估。Brier 分数越低越好。v3.2 及后续版本显示校准概率，超过 15% 为关注，超过对应阈值为预警，超过 40% 为高风险。</p>
        <p v-if="data.metrics.some(m => m.model_version === 'preflight-v4')" class="muted">
          v4 根据上月飞机周转记录推断可能的前序航班，实际执飞飞机可能不同。缺少传播数据时使用 v3.2。
        </p>
        <table class="table">
          <thead><tr><th>模型 / 阈值</th><th>起飞前</th><th>评分</th><th>迟到</th><th>天气缺失</th><th>预警</th><th>平均预警提前量</th><th>已评估</th><th>精确率</th><th>召回率</th><th>延误 F1</th><th>Brier</th></tr></thead>
          <tbody><tr v-for="m in data.metrics" :key="m.model_version + m.horizon">
            <td>{{ m.model_version }} / {{ (100 * m.threshold).toFixed(2) + '%' }}</td><td>{{ m.horizon }} 分钟</td>
            <td>{{ m.scored }}</td><td>{{ m.late }}</td><td>{{ percent(m.weather_missing_rate) }}</td><td>{{ m.warnings }}</td>
            <td>{{ m.avg_lead == null ? '—' : Number(m.avg_lead).toFixed(1) + ' 分钟' }}</td>
            <td>{{ m.evaluated }}</td><td>{{ ratio(m.hits, m.predicted_positive) }}</td><td>{{ ratio(m.hits, m.positives) }}</td>
            <td>{{ ratio(2 * m.hits, Number(m.predicted_positive) + Number(m.positives)) }}</td>
            <td>{{ m.brier == null ? '—' : Number(m.brier).toFixed(4) }}</td>
          </tr></tbody>
        </table>
        <div class="row">
          <h3>到达结果</h3>
          <template v-if="run">
            <select v-model="outcomeFilter" aria-label="结果筛选" @change="changePage(1)">
              <option value="all">全部结果</option><option value="hit">命中</option>
              <option value="false">误报</option><option value="miss">漏报</option>
            </select>
            <button class="btn" :disabled="page === 1" @click="changePage(page-1)">上一页</button>
            第 {{ page }} 页
            <button class="btn" :disabled="!data.more" @click="changePage(page+1)">下一页</button>
          </template>
          <span v-else class="muted">最近 20 条 · 选择批次可筛选和翻页</span>
        </div>
        <table class="table" v-if="data.results.length">
          <thead><tr><th>航班</th><th>航线</th><th>起飞前</th><th>风险分</th><th>等级 / 变化</th><th>到达延误</th><th>对照</th><th>主要影响因素</th></tr></thead>
          <tbody><tr v-for="r in data.results" :key="r.seq + '-' + r.horizon">
            <td>{{ r.airline }}{{ r.fl_number }}</td><td>{{ r.origin }} → {{ r.dest }}</td>
            <td>{{ r.horizon }} 分钟</td><td :title="rawTitle(r)">{{ scores(r) }}</td>
            <td>{{ levels[r.risk] }} / {{ changes[r.transition_type] }}</td>
            <td>{{ r.arr_delay == null ? '—' : r.arr_delay + ' 分钟' }}</td><td>{{ outcome(r) }}</td>
            <td><details v-if="r.explanation"><summary>{{ factors(r)[0] || '影响较小' }}</summary><div v-for="a in factors(r).slice(1)" :key="a">{{ a }}</div></details><span v-else>—</span></td>
          </tr></tbody>
        </table>
        <p v-else class="muted">{{ run ? '当前条件没有匹配结果' : '等待到达结果' }}</p>
      </template>
    </template>
  </section>
</template>

<script setup>
import { computed, ref, onMounted, onUnmounted } from 'vue'
import { api } from '../api'

const props = defineProps({ compact: Boolean })
const data = ref({})
const error = ref('')
const levels = { LOW: '正常', WATCH: '关注', WARN: '预警', CRITICAL: '高风险' }
const pct = (n) => (100 * Number(n)).toFixed(1) + '%'
const jobs = { RUNNING: '训练中', KEPT: '保留原模型', PUBLISHED: '已发布', FAILED: '训练失败' }
const percent = n => n == null ? '—' : pct(n)
const decimal = n => n == null ? '—' : Number(n).toFixed(4)
function healthText(h) {
  if (h.health === 'PENDING') return '样本不足'
  if (h.health === 'OK') return '正常'
  const reasons = []
  if (h.sensitivity < .6) reasons.push('召回偏低')
  if (h.ece > .05) reasons.push('校准偏差')
  if (h.previous_brier != null && h.brier > Number(h.previous_brier) + .02) reasons.push('Brier 上升')
  return reasons.join(' · ') || '需复核'
}
const groups = { turn: '前序周转', arrivals: '进港压力', fleet: '航司积压', airport: '机场运行', weather: '天气' }
function factors(row) {
  const items = typeof row.explanation === 'string' ? JSON.parse(row.explanation) : row.explanation
  return items.map(a => groups[a.group] + ' ' + (a.delta > 0 ? '+' : '') + (100 * a.delta).toFixed(1))
}
const changes = { FIRST: '首次评分', NEW: '新增预警', UP: '升级', DOWN: '降级', CLEARED: '预警解除',
  PERSISTENT: '持续预警', STABLE: '等级不变', LATE: '评分迟到' }
const scores = f => f.previous_score == null ? pct(f.score) : pct(f.previous_score) + ' → ' + pct(f.score)
const rawTitle = f => f.raw_score == null ? '原始风险分' : '校准前 ' + pct(f.raw_score)
const ratio = (a, b) => Number(b) ? pct(a / b) : '—'
function outcome(r) {
  if (r.cancelled) return '取消'
  if (r.diverted) return '备降'
  if (r.actual == null) return '缺失'
  if (!Number(r.timely)) return '评分迟到'
  if (Number(r.warned)) return Number(r.actual) ? '命中' : '误报'
  return Number(r.actual) ? '漏报' : '正确未报'
}
const runs = ref([])
const day = ref('')
const filteredRuns = computed(() => runs.value.filter(r =>
  !day.value || (r.first_day <= day.value && r.last_day >= day.value)))
const runsError = ref('')
const run = ref('')
const page = ref(1)
const outcomeFilter = ref('all')
let timer, version = 0, runVersion = 0
let loading = false

function changePage(n) {
  page.value = n
  data.value = {}
  refresh(true)
}
function resetRun() {
  run.value = day.value ? filteredRuns.value[0]?.run_id || '' : ''
  selectRun()
}
function selectRun() {
  if (!run.value && filteredRuns.value.length) day.value = ''
  outcomeFilter.value = 'all'
  changePage(1)
}
async function reload() {
  refresh(true)
  if (props.compact) return
  const id = ++runVersion
  try {
    const list = await api.runs()
    if (id !== runVersion) return
    runs.value = list
    if (day.value && !run.value && filteredRuns.value.length) resetRun()
    runsError.value = ''
  } catch {
    if (id === runVersion) runsError.value = '批次列表读取失败，请刷新'
  }
}
async function refresh(force = false) {
  if (day.value && !run.value) {
    version++
    loading = false
    return
  }
  if (!force && (run.value || loading)) return
  const id = ++version
  loading = true
  error.value = ''
  try {
    const result = await api.preflight(run.value
      ? { run: run.value, page: page.value, outcome: outcomeFilter.value } : {})
    if (id === version) data.value = result
  } catch (e) {
    if (id === version) error.value = '预测暂不可用 · ' + e.message
  } finally {
    if (id === version) loading = false
  }
}
onMounted(() => { reload(); timer = setInterval(refresh, 3000) })
onUnmounted(() => { clearInterval(timer); version++; runVersion++ })
</script>

<style scoped>
.preflight { margin-bottom: 16px; overflow-x: auto; }
.preflight h3 { margin: 10px 0; }
.preflight a { color: #59baff; display: inline-block; margin-top: 12px; }
.monitor { padding-bottom: 10px; border-bottom: 1px solid #32506b; margin-bottom: 12px; }
.problem { color: var(--red); }
summary { cursor: pointer; color: #59baff; }
.tag.WATCH { color: #59baff; background: rgba(89,186,255,.12); }
.preflight .table { white-space: nowrap; }
</style>
