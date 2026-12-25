<template>
  <details class="card controls" @toggle="toggle">
    <summary>预测回放控制 · {{ label }}</summary>
    <p class="muted">按机场当地日期回放一天。新批次保留历史记录，暂停与续播沿用当前位点。建议 120×，高倍速可能导致评分迟到。</p>
    <p v-if="speed >= 720" class="muted">快速演示模式 · 30 分钟预警的处理时间最多只有 {{ 1800 / speed }} 秒，迟到评分不参与评估。</p>
    <p v-if="state.canStart === false && !state.running && !state.canResume" class="muted">当前批次由命令行管理，请先完成该批次。</p>
    <div class="row">
      <input type="date" v-model="date" min="2023-01-01" max="2023-08-31" :disabled="!state.canStart" />
      <select v-model="speed" aria-label="回放倍速" :disabled="state.running">
        <option v-for="n in [30,120,360,720,1440]" :key="n" :value="n">{{ n }}×</option>
      </select>
      <input type="password" v-model="token" placeholder="回放口令" autocomplete="off" />
      <button class="btn primary" :disabled="busy || !token || !date || !state.canStart" @click="send('start')">开始新批次</button>
      <button class="btn" :disabled="busy || !token || !state.running || state.pausing" @click="send('pause')">暂停</button>
      <button class="btn" :disabled="busy || !token || !state.canResume" @click="send('resume')">继续回放</button>
    </div>
    <p v-if="error || state.failed" role="alert">{{ error || '回放进程异常退出，请检查 web-replay.out' }}</p>
  </details>
</template>

<script setup>
import { computed, ref, onUnmounted } from 'vue'
import { api } from '../api'

const emit = defineEmits(['change'])
const state = ref({})
const date = ref('2023-06-15')
const speed = ref(120)
const token = ref('')
const busy = ref(false)
const error = ref('')
const label = computed(() => state.value.pausing ? '正在暂停' : state.value.running ? '准备或发送中'
  : state.value.canResume ? '可续播' : state.value.canStart ? '可开始' : '展开查看')
let timer, version = 0
async function poll() {
  if (busy.value) return
  const id = ++version
  try {
    const next = await api.replay()
    if (id !== version) return
    if (state.value.running && !next.running) emit('change')
    state.value = next
    if (next.canResume || (next.running && next.date)) date.value = next.date
    if (error.value === '无法获取回放状态') error.value = ''
  } catch {
    if (id === version) error.value = '无法获取回放状态'
  }
}
function toggle(event) {
  clearInterval(timer)
  if (event.target.open) {
    poll()
    timer = setInterval(poll, 2500)
  } else token.value = ''
}
async function send(action) {
  if (action === 'start' && !confirm('开始新的预测回放？大屏将切换到新批次。')) return
  busy.value = true
  version++
  error.value = ''
  try {
    state.value = await api.control(action, { date: date.value, speed: speed.value }, token.value)
    emit('change')
  } catch (e) {
    error.value = e.message
  } finally {
    busy.value = false
  }
}
onUnmounted(() => clearInterval(timer))
</script>

<style scoped>
.controls { margin-bottom: 14px; font-size: 13px; }
summary { cursor: pointer; color: var(--cyan); }
[role=alert] { color: var(--red); }
</style>
