<template>
  <div>
    <div class="page-head">
      <div>
        <h2>预测与模型</h2>
        <p>实时预测与离线模型评测 · 两种结果独立展示</p>
      </div>
      <div class="muted" v-if="latest">离线模型：{{ latest.model_name }} · {{ latest.model_version }}</div>
    </div>

    <Preflight />
    <h3>离线评测 · 2019–2021 训练 / 2022 验证 / 2023 测试</h3>
    <div v-if="loading" class="empty">正在读取离线评测…</div>
    <div v-if="error" class="card">{{ error }} <button class="btn" @click="load">重试</button></div>

    <div class="grid cards" style="margin-bottom: 16px" v-if="latest">
      <div class="card"><h3>测试 AUC</h3><div class="metric">{{ fmt(latest.auc) }}</div></div>
      <div class="card"><h3>测试 PR-AUC</h3><div class="metric">{{ fmt(latest.pr_auc) }}</div></div>
      <div class="card"><h3>验证 AUC</h3><div class="metric">{{ fmt(latest.val_auc) }}</div></div>
      <div class="card"><h3>调优阈值</h3><div class="metric">{{ latest.threshold == null ? '—' : Number(latest.threshold).toFixed(3) }}</div></div>
      <div class="card"><h3>Accuracy</h3><div class="metric">{{ pct(latest.accuracy) }}</div></div>
      <div class="card"><h3>延误 F1</h3><div class="metric">{{ fmt(latest.positive_f1) }}</div></div>
      <div class="card"><h3>加权 F1</h3><div class="metric">{{ fmt(latest.f1) }}</div></div>
      <div class="card"><h3>Precision</h3><div class="metric">{{ fmt(latest.precision_score) }}</div></div>
      <div class="card"><h3>Recall</h3><div class="metric">{{ fmt(latest.recall_score) }}</div></div>
    </div>

    <div class="grid" style="grid-template-columns: 0.85fr 1.15fr; margin-bottom: 16px">
      <div class="card chart-card"><h3>混淆矩阵</h3><div ref="cmEl" class="chart"></div></div>
      <div class="card chart-card"><h3>特征重要性 Top 15</h3><div ref="fiEl" class="chart"></div></div>
    </div>

    <div class="card" style="margin-bottom: 16px">
      <h3>离线模型效果对比</h3>
      <ModelComparison :key="metrics.map(m => m.model_version).join()" v-if="metrics.length > 1" :metrics="metrics" :current="latest.model_version" />
      <p class="muted">旧版 RF / GBT 仅记录调优阈值，实际分类使用默认阈值。修复后的版本带 v2 标识。</p>
      <table class="table" v-if="metrics.length">
        <thead><tr><th>模型</th><th>版本</th><th>验证 AUC</th><th>测试 AUC</th><th>PR-AUC</th><th>阈值</th><th>Accuracy</th><th>延误 F1</th><th>加权 F1</th><th>训练时间</th></tr></thead>
        <tbody>
          <tr v-for="m in metrics" :key="m.model_version">
            <td>{{ m.model_name }}</td>
            <td class="mono">{{ m.model_version }}</td>
            <td>{{ fmt(m.val_auc) }}</td>
            <td>{{ fmt(m.auc) }}</td>
            <td>{{ fmt(m.pr_auc) }}</td>
            <td>{{ m.threshold == null ? '—' : Number(m.threshold).toFixed(3) }}</td>
            <td>{{ pct(m.accuracy) }}</td>
            <td>{{ fmt(m.positive_f1) }}</td>
            <td>{{ fmt(m.f1) }}</td>
            <td class="mono">{{ m.train_time }}</td>
          </tr>
        </tbody>
      </table>
      <div v-else-if="!loading && !error" class="empty">暂无模型指标</div>
    </div>

    <div class="card">
      <h3>高风险航班（2023 测试集离线评分，按预测分数降序）</h3>
      <div v-if="!predictions.length" class="empty">{{ loading ? '正在读取…' : predictionError || '暂无预测结果' }}</div>
      <table v-else class="table">
        <thead><tr><th>日期</th><th>航司</th><th>航班号</th><th>航线</th><th>计划起飞</th><th>风险分</th><th>预测</th></tr></thead>
        <tbody>
          <tr v-for="p in predictions" :key="p.fl_date + p.airline_code + p.fl_number">
            <td>{{ p.fl_date }}</td>
            <td>{{ p.airline_code }}</td>
            <td>{{ p.fl_number }}</td>
            <td>{{ p.origin }} → {{ p.dest }}</td>
            <td class="mono">{{ p.crs_dep_time }}</td>
            <td>{{ fmt(p.predict_score) }}</td>
            <td><span class="tag" :class="p.predict_label ? 'delayed' : 'ontime'">{{ p.predict_label ? '延误' : '准点' }}</span></td>
          </tr>
        </tbody>
      </table>
    </div>
  </div>
</template>

<script setup>
import ModelComparison from './ModelComparison.vue'
import Preflight from './Preflight.vue'
import { nextTick, onMounted, onUnmounted, ref } from 'vue'
import * as echarts from 'echarts'
import { api } from '../api'

const metrics = ref([])
const predictions = ref([])
const latest = ref(null)
const error = ref('')
const loading = ref(true)
let disposed = false
const cmEl = ref(null)
const fiEl = ref(null)
let cmChart = null
let fiChart = null

const fmt = (v) => (v === null || v === undefined ? '—' : Number(v).toFixed(4))
const pct = (v) => (v === null || v === undefined ? '—' : (Number(v) * 100).toFixed(2) + '%')

function parseJson(value, fallback) {
  if (!value) return fallback
  if (typeof value === 'object') return value
  try { return JSON.parse(value) } catch { return fallback }
}

function renderConfusion() {
  if (!cmChart || !latest.value) return
  const cm = parseJson(latest.value.confusion_matrix, {})
  const data = []
  for (let y = 0; y <= 1; y++) {
    for (let x = 0; x <= 1; x++) {
      data.push([x, y, Number(cm[`${y}->${x}`] || 0)])
    }
  }
  const max = Math.max(1, ...data.map((d) => d[2]))
  cmChart.setOption({
    backgroundColor: 'transparent',
    tooltip: { formatter: (p) => `实际 ${p.value[1]} / 预测 ${p.value[0]}<br/>${p.value[2]} 条` },
    grid: { left: 54, right: 20, top: 20, bottom: 42 },
    xAxis: { type: 'category', data: ['预测准点', '预测延误'], axisLabel: { color: '#8ea3c7' }, splitArea: { show: true } },
    yAxis: { type: 'category', data: ['实际准点', '实际延误'], axisLabel: { color: '#8ea3c7' }, splitArea: { show: true } },
    visualMap: {
      min: 0, max, calculable: false, orient: 'horizontal', left: 'center', bottom: 0,
      textStyle: { color: '#8ea3c7', fontSize: 10 },
      inRange: { color: ['#0f2447', '#2f6fd0', '#35e0d0'] }
    },
    series: [{ type: 'heatmap', data, label: { show: true, color: '#e8f0ff', fontSize: 12 }, itemStyle: { borderColor: '#070d1b', borderWidth: 2 } }]
  })
}

function renderImportance() {
  if (!fiChart || !latest.value) return
  const items = parseJson(latest.value.feature_importance, []).slice(0, 15).reverse()
  fiChart.setOption({
    backgroundColor: 'transparent',
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
    grid: { left: 210, right: 30, top: 14, bottom: 22 },
    xAxis: { type: 'value', axisLabel: { color: '#8ea3c7', fontSize: 10 }, splitLine: { lineStyle: { color: 'rgba(94,129,189,.14)' } } },
    yAxis: {
      type: 'category',
      data: items.map((i) => i.feature),
      axisLabel: {
        color: '#8ea3c7', fontSize: 9,
        formatter: (v) => (v && String(v).length > 24 ? String(v).slice(0, 23) + '…' : v)
      },
      axisLine: { lineStyle: { color: 'rgba(142,163,199,.35)' } }
    },
    series: [{ type: 'bar', data: items.map((i) => i.importance), barWidth: 10, itemStyle: { color: '#4f9cff', borderRadius: [0, 5, 5, 0] } }]
  })
}

const predictionError = ref('')
async function load() {
  if (disposed) return
  loading.value = true
  error.value = ''
  const [m, p] = await Promise.allSettled([api.modelMetrics(), api.predictionsTop(20)])
  if (disposed) return
  loading.value = false
  metrics.value = m.value || []
  predictions.value = p.value || []
  predictionError.value = p.status === 'rejected' ? '高风险列表读取失败' : ''
  error.value = [m.status === 'rejected' ? '模型指标读取失败' : '', predictionError.value].filter(Boolean).join(' · ')
  const version = predictions.value[0]?.model_version
  latest.value = metrics.value.find(x => x.model_version === version) || null
  if (!latest.value && metrics.value.length) {
    latest.value = metrics.value[0]
    error.value = [error.value, '未匹配到发布版本，展示最近一条评测'].filter(Boolean).join(' · ')
  }
  await nextTick()
  if (disposed) return
  cmChart.clear()
  fiChart.clear()
  renderConfusion()
  renderImportance()
}

function onResize() { cmChart?.resize(); fiChart?.resize() }

onMounted(() => {
  cmChart = echarts.init(cmEl.value)
  fiChart = echarts.init(fiEl.value)
  load()
  window.addEventListener('resize', onResize)
})

onUnmounted(() => {
  disposed = true
  window.removeEventListener('resize', onResize)
  cmChart?.dispose()
  fiChart?.dispose()
})
</script>
