<template>
  <div>
    <div class="page-head">
      <div>
        <h2>航班明细</h2>
        <p><span v-if="range">{{ range }} · </span>按到达延误筛选，起飞和到达分别按延误 ≥ 15 分钟判定</p>
      </div>
      <div class="muted" v-if="total">共 {{ total }} 条</div>
    </div>

    <div class="card" style="margin-bottom: 16px">
      <div class="row">
        <input v-model="filters.date" type="date" />
        <input v-model="filters.airline" placeholder="航司代码 如 AA" maxlength="3" />
        <input v-model="filters.number" type="number" min="0" placeholder="航班号" style="width:95px" />
        <input v-model="filters.origin" placeholder="出发机场" maxlength="4" />
        <input v-model="filters.dest" placeholder="到达机场" maxlength="4" />
        <input v-model="filters.minDelay" type="number" aria-label="到达延误下限" placeholder="到达≥" style="width: 90px" />
        <input v-model="filters.maxDelay" type="number" aria-label="到达延误上限" placeholder="到达≤" style="width: 90px" />
        <button class="btn primary" @click="load(1)">查询</button>
        <button class="btn" @click="reset">重置</button>
      </div>
    </div>

    <div v-if="error" class="card" style="border-color: rgba(255,93,108,.5); color: var(--red); margin-bottom: 16px">{{ error }}</div>

    <div class="card">
      <div v-if="loading" class="empty">正在查询…</div>
      <div v-else-if="error" class="empty"><button class="btn" @click="load(1)">重试</button></div>
      <div v-else-if="!rows.length" class="empty">{{ range ? '没有匹配的航班，请调整筛选条件' : '航班数据尚未载入' }}</div>
      <table v-else class="table">
        <thead>
          <tr><th>日期</th><th>航司</th><th>航班号</th><th>航线</th><th>计划起飞</th><th>起飞延误</th><th>到达延误</th><th>起飞状态</th><th>到达状态</th></tr>
        </thead>
        <tbody>
          <tr v-for="r in rows" :key="r.rowkey" style="cursor: pointer" @click="openDetail(r)">
            <td>{{ r.fl_date }}</td>
            <td>{{ r.airline_code }}</td>
            <td>{{ r.fl_number }}</td>
            <td>{{ r.origin }} → {{ r.dest }}</td>
            <td class="mono">{{ r.crs_dep_time }}</td>
            <td>{{ dash(r.dep_delay) }}</td>
            <td>{{ dash(r.arr_delay) }}</td>
            <td><span class="tag" :class="departure(r)">{{ statusText(departure(r)) }}</span></td>
            <td><span class="tag" :class="r.status">{{ statusText(r.status) }}</span></td>
          </tr>
        </tbody>
      </table>

      <div class="row" style="justify-content: flex-end; margin-top: 14px" v-if="rows.length && !loading && !error">
        <button class="btn" :disabled="page <= 1" @click="load(page - 1)">上一页</button>
        <span class="muted">第 {{ page }} / {{ totalPages }} 页</span>
        <button class="btn" :disabled="page >= totalPages" @click="load(page + 1)">下一页</button>
      </div>
    </div>

    <div v-if="showDetail" class="modal-mask" @click.self="showDetail = false">
      <div class="modal">
        <div class="row" style="justify-content: space-between">
          <h3>{{ selected.airline_code }}{{ selected.fl_number }} · {{ selected.origin }} → {{ selected.dest }}</h3>
          <button class="btn" @click="showDetail = false">关闭</button>
        </div>
        <div v-if="detailLoading" class="empty">读取中…</div>
        <div v-else-if="detailError" class="empty">{{ detailError }} <button class="btn" @click="openDetail(selected)">重试</button></div>
        <div v-else-if="!detailKeys.length" class="empty">暂无该航班的详细记录</div>
        <div v-else class="kv">
          <template v-for="k in detailKeys" :key="k">
            <div class="k">{{ label(k) }}</div>
            <div class="mono">{{ display(k) }}</div>
          </template>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { api } from '../api'

const filters = reactive({ date: '', number: '', airline: '', origin: '', dest: '', minDelay: '', maxDelay: '' })
const range = ref('')
const loading = ref(true)
const selected = ref(null)
const detailError = ref('')
let listId = 0
let detailId = 0
const rows = ref([])
const total = ref(0)
const page = ref(1)
const size = 20
const error = ref('')
const showDetail = ref(false)
const detailLoading = ref(false)
const detail = ref({})

const totalPages = computed(() => Math.max(1, Math.ceil(total.value / size)))
const detailKeys = computed(() => Object.keys(detail.value).filter((k) => !k.endsWith('_timestamp') && k !== 'rowkey'))

const statusText = (s) => ({ ontime: '准点', delayed: '延误', cancelled: '取消', unknown: '未知' }[s] || s)
const dash = (v) => (v === null || v === undefined ? '—' : Number(v).toFixed(0))

function label(k) {
  return {
    'info:airline': '航司', 'info:dest': '到达机场', 'info:dep_delay': '起飞延误',
    'info:arr_delay': '到达延误', 'info:cancelled': '取消', 'info:dep_status': '起飞状态', 'info:status': '到达状态',
    'info:updated_at': '更新时间'
  }[k] || k
}

function departure(r) {
  if (Number(r.cancelled)) return 'cancelled'
  return r.dep_delay == null ? 'unknown' : r.dep_delay >= 15 ? 'delayed' : 'ontime'
}

function display(k) {
  const value = detail.value[k]
  if (k.endsWith('status')) return statusText(value)
  if (k === 'info:cancelled') return Number(value) ? '是' : '否'
  return value ?? '—'
}

async function load(p = 1) {
  const id = ++listId
  loading.value = true
  error.value = ''
  total.value = 0
  try {
    if (filters.minDelay !== '' && filters.maxDelay !== '' && filters.minDelay > filters.maxDelay)
      throw new Error('到达延误下限不能大于上限')
    if (filters.number !== '' && (!Number.isInteger(filters.number) || filters.number < 0))
      throw new Error('请输入有效的航班号')
    const params = { page: p, size }
    for (const [key, value] of Object.entries(filters)) {
      if (String(value).trim()) params[key] = String(value).trim()
    }
    const data = await api.flights(params)
    if (id !== listId) return
    range.value = data.first_date ? data.first_date + ' 至 ' + data.last_date : ''
    rows.value = data.rows || []
    total.value = data.total || 0
    page.value = p
  } catch (e) {
    if (id === listId) error.value = '查询失败：' + e.message
  } finally {
    if (id === listId) loading.value = false
  }
}

function reset() {
  Object.assign(filters, { date: '', number: '', airline: '', origin: '', dest: '', minDelay: '', maxDelay: '' })
  load(1)
}

async function openDetail(row) {
  const id = ++detailId
  selected.value = row
  showDetail.value = true
  detailLoading.value = true
  detailError.value = ''
  detail.value = {}
  try {
    const record = await api.flightDetail(row.rowkey)
    if (id === detailId) detail.value = record || {}
  } catch {
    if (id === detailId) detailError.value = '航班明细读取失败，请重试'
  } finally {
    if (id === detailId) detailLoading.value = false
  }
}

onMounted(() => load(1))
</script>
