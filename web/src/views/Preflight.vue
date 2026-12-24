<template>
  <section class="card preflight">
    <div class="page-head">
      <h3>起飞前预警 · 到达延误 ≥ 15 分钟</h3>
      <span class="muted">{{ data.run_id === 'live' ? '实时接入' : '回放 ' + (data.run_id || '').slice(0, 8) }} · 每 3 秒刷新</span>
    </div>
    <div v-if="error" class="empty">{{ error }}</div>
    <template v-else-if="data.upcoming">
      <p v-if="!data.upcoming.length" class="muted">当前没有待起飞的预测。{{ data.run_id === 'live' ? '等待计划事件或预测回放。' : '' }}</p>
      <template v-else>
        <p>待起飞 {{ data.upcoming[0].active_count }} 架 · 关注 {{ data.upcoming[0].watch_count }} 架 · 预警 {{ data.upcoming[0].alert_count }} 架（含高风险 {{ data.upcoming[0].critical_count }} 架） · 按风险等级展示前 {{ compact ? 5 : 30 }} 架</p>
        <table class="table">
          <thead><tr><th>航班</th><th>航线</th><th>计划起飞（当地）</th><th>评分提前量</th><th>风险分</th><th>预警</th><th>变化</th></tr></thead>
          <tbody><tr v-for="f in data.upcoming.slice(0, compact ? 5 : 30)" :key="f.seq">
            <td>{{ f.airline }}{{ f.fl_number }}</td><td>{{ f.origin }} → {{ f.dest }}</td>
            <td>{{ f.scheduled_time.replace('T',' ') }}</td><td>{{ Number(f.minutes_ahead).toFixed(1) }} 分钟</td>
            <td :title="rawTitle(f)">{{ scores(f) }}</td><td><span :class="['tag', f.risk]">{{ levels[f.risk] }}</span></td><td>{{ changes[f.transition_type] }}</td>
          </tr></tbody>
        </table>
      </template>
      <router-link v-if="compact" to="/prediction">查看预测效果与实际到达结果 →</router-link>
      <template v-else-if="data.metrics.length">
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
          <thead><tr><th>模型 / 阈值</th><th>起飞前</th><th>评分</th><th>迟到</th><th>预警</th><th>平均预警提前量</th><th>已评估</th><th>精确率</th><th>召回率</th><th>延误 F1</th><th>Brier</th></tr></thead>
          <tbody><tr v-for="m in data.metrics" :key="m.model_version + m.horizon">
            <td>{{ m.model_version }} / {{ (100 * m.threshold).toFixed(2) + '%' }}</td><td>{{ m.horizon }} 分钟</td>
            <td>{{ m.scored }}</td><td>{{ m.late }}</td><td>{{ m.warnings }}</td>
            <td>{{ m.avg_lead == null ? '—' : Number(m.avg_lead).toFixed(1) + ' 分钟' }}</td>
            <td>{{ m.evaluated }}</td><td>{{ ratio(m.hits, m.predicted_positive) }}</td><td>{{ ratio(m.hits, m.positives) }}</td>
            <td>{{ ratio(2 * m.hits, Number(m.predicted_positive) + Number(m.positives)) }}</td>
            <td>{{ m.brier == null ? '—' : Number(m.brier).toFixed(4) }}</td>
          </tr></tbody>
        </table>
        <h3>最近到达结果</h3>
        <table class="table" v-if="data.results.length">
          <thead><tr><th>航班</th><th>航线</th><th>起飞前</th><th>风险分</th><th>等级 / 变化</th><th>到达延误</th><th>对照</th></tr></thead>
          <tbody><tr v-for="r in data.results" :key="r.seq + '-' + r.horizon">
            <td>{{ r.airline }}{{ r.fl_number }}</td><td>{{ r.origin }} → {{ r.dest }}</td>
            <td>{{ r.horizon }} 分钟</td><td :title="rawTitle(r)">{{ scores(r) }}</td>
            <td>{{ levels[r.risk] }} / {{ changes[r.transition_type] }}</td>
            <td>{{ r.arr_delay == null ? '—' : r.arr_delay + ' 分钟' }}</td><td>{{ outcome(r) }}</td>
          </tr></tbody>
        </table>
        <p v-else class="muted">等待到达结果</p>
      </template>
    </template>
  </section>
</template>

<script setup>
import { ref, onMounted, onUnmounted } from 'vue'
import { api } from '../api'

defineProps({ compact: Boolean })
const data = ref({})
const error = ref('')
const levels = { LOW: '正常', WATCH: '关注', WARN: '预警', CRITICAL: '高风险' }
const pct = (n) => (100 * Number(n)).toFixed(1) + '%'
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
let timer
let loading = false
async function refresh() {
  if (loading) return
  loading = true
  try {
    data.value = await api.preflight()
    error.value = ''
  } catch (e) {
    error.value = '实时预测暂不可用 · ' + e.message
  } finally {
    loading = false
  }
}
onMounted(() => { refresh(); timer = setInterval(refresh, 3000) })
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.preflight { margin-bottom: 16px; overflow-x: auto; }
.preflight h3 { margin: 10px 0; }
.preflight a { color: #59baff; display: inline-block; margin-top: 12px; }
.tag.WATCH { color: #59baff; background: rgba(89,186,255,.12); }
.preflight .table { white-space: nowrap; }
</style>
