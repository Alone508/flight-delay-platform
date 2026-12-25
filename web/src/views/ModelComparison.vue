<template>
  <div class="comparison">
    <div class="row">
      <label v-for="(name, i) in ['基准版本', '对比版本']" :key="name">
        {{ name }}
        <select v-model="choice[i]" :aria-label="name">
          <option v-for="m in metrics" :key="m.model_version" :value="m.model_version"
            :disabled="m.model_version === choice[1-i]">{{ m.model_version }}</option>
        </select>
      </label>
    </div>
    <p class="muted">蓝色为基准，青色为对比。差值为对比减基准，按 0–1 原始量纲展示。切换仅用于查看，不更改发布模型。</p>
    <p v-if="choice.some(x => !x.includes('-v2'))" class="muted">包含旧版指标，训练与阈值口径不同，请勿直接据此选模。</p>
    <div class="measure" v-for="[key, label] in fields" :key="key">
      <span>{{ label }}</span>
      <div>
        <div class="bar" v-for="m in pair" :key="m.model_version">
          <i :style="{width: (m[key] || 0) * 100 + '%'}"></i>
        </div>
      </div>
      <span v-for="m in pair" :key="m.model_version">{{ format(m[key]) }}</span>
      <strong>{{ delta(key) }}</strong>
    </div>
  </div>
</template>

<script setup>
import { computed, ref } from 'vue'
const props = defineProps({ metrics: Array, current: String })
const other = props.metrics.find(m => m.model_version !== props.current)
const choice = ref([props.current, other.model_version])
const pair = computed(() => choice.value.map(id => props.metrics.find(m => m.model_version === id)))
const fields = [['val_auc', '验证 AUC'], ['auc', '测试 ROC-AUC'], ['pr_auc', 'PR-AUC'],
  ['precision_score', '精确率'], ['recall_score', '召回率'], ['positive_f1', '延误 F1']]
const format = x => x == null ? '—' : Number(x).toFixed(4)
function delta(key) {
  const [a, b] = pair.value
  if (a[key] == null || b[key] == null) return '—'
  return (b[key] > a[key] ? '+' : '') + format(b[key] - a[key])
}
</script>

<style scoped>
.comparison { margin: 16px 0; font-size: 13px; }
.measure { display: grid; grid-template-columns: 110px 1fr repeat(3, 70px); gap: 16px; align-items: center; padding: 6px 0; font-variant-numeric: tabular-nums; }
.bar { height: 6px; margin: 3px 0; background: var(--line); }
.bar i { display: block; height: 100%; background: var(--blue); }
.bar + .bar i { background: var(--cyan); }
</style>
