<!-- The card arbiter's board, the Monitor screen's Services tab (docs/api.md, 「The console face」):
     the master's row, then the whole board, then each group of the rules with its memory and a tile
     per node's card, then the nodes no group chooses, then the events.
     It reads the master's state API alone, through its event stream, and changes nothing. -->
<template>
  <div class="flex flex-col gap-6">
    <p v-if="failed" role="alert" class="text-sm text-error wrap-anywhere">{{ $t("arbiter.error.master") }} <span class="font-mono">{{ failed }}</span></p>

    <SkeletonStatus v-if="loading && !state" as="div" :label="$t('arbiter.status.loading')" class="flex flex-col gap-4">
      <SkeletonBar class="h-5 w-64 max-w-full" />
      <SkeletonBar class="h-80 w-full" />
      <div class="grid grid-cols-[repeat(auto-fill,minmax(min(100%,22rem),1fr))] gap-4">
        <SkeletonBar v-for="n in 3" :key="n" class="h-72 w-full" />
      </div>
    </SkeletonStatus>

    <template v-if="state">
      <dl class="flex flex-wrap items-center gap-x-4 gap-y-1 text-sm">
        <div class="flex items-center gap-2">
          <dt class="text-muted">{{ $t("arbiter.label.master") }}</dt>
          <dd><UBadge :label="failed ? $t('arbiter.status.lost') : $t('arbiter.status.connected')" :color="failed ? 'error' : 'success'" variant="subtle" /></dd>
        </div>
        <div class="flex items-center gap-2">
          <dt class="text-muted">{{ $t("arbiter.label.version") }}</dt>
          <dd class="font-mono">{{ state.master.version }}</dd>
        </div>
        <div v-if="state.master.rulesError" class="flex min-w-0 items-center gap-2">
          <dt class="text-muted">{{ $t("arbiter.label.rules") }}</dt>
          <dd class="min-w-0 truncate text-error" :title="state.master.rulesError">{{ $t("arbiter.status.rules_error") }}</dd>
        </div>
      </dl>

      <CardsBoard v-if="shown" :board="shown" :labels="labels" />

      <section v-for="section in sections(state)" :key="section.name || 'others'" class="flex flex-col gap-4">
        <div class="flex flex-col gap-2">
          <h2 class="text-lg font-medium">{{ section.name || $t("arbiter.label.others") }}</h2>
          <div v-if="section.pool || section.totalMiB !== null" class="flex flex-wrap items-center gap-x-3 gap-y-1">
            <UBadge v-if="section.pool" :label="$t('arbiter.label.pool')" color="neutral" variant="subtle" />
            <span v-if="section.totalMiB !== null" class="text-sm tabular-nums text-muted">
              {{ $t("arbiter.label.free") }} {{ mibText($t, section.freeMiB) }} / {{ mibText($t, section.totalMiB) }}
            </span>
          </div>
        </div>
        <UProgress v-if="section.totalMiB" :model-value="Math.round(((section.totalMiB - (section.freeMiB ?? 0)) / section.totalMiB) * 1000) / 10" :max="100" size="sm" aria-hidden="true" />
        <div class="grid grid-cols-[repeat(auto-fill,minmax(min(100%,22rem),1fr))] gap-4">
          <CardNodeTile v-for="node in section.nodes" :key="node.name" :node="node" :label="labels.get(node.name) ?? node.name" :now="now" :tone="shown?.tone ?? palette([])" />
        </div>
      </section>

      <!-- The order the rules keep among the cards' occupants, read here and changed only in the rules file. -->
      <section v-if="state.tiers.length > 0 || state.services.length > 0" class="flex flex-col gap-3" data-cards-priority>
        <div class="flex flex-col gap-1">
          <h2 class="text-lg font-medium">{{ $t("arbiter.label.priority") }}</h2>
          <p class="text-sm text-muted wrap-anywhere">{{ $t("arbiter.label.priority_rule", { file: state.master.rulesFile }) }}</p>
        </div>

        <DataTable v-if="state.tiers.length > 0" :data="tierRows" :columns="tierColumns" layout="own">
          <template #occupant-cell="{ row }">
            <span :class="CELL_TEXT" class="ps-4 font-mono text-sm text-highlighted">{{ row.original.occupant }}</span>
          </template>
          <template #tier-cell="{ row }">
            <span :class="CELL_TEXT" class="text-sm tabular-nums text-highlighted">{{ figure(row.original.tier) }}</span>
          </template>
          <template #nodes-cell="{ row }">
            <span :class="[CELL_TEXT, row.original.nodes.length === 0 ? 'text-muted' : 'text-highlighted']" class="text-sm">{{ nodesText(row.original.nodes) }}</span>
          </template>
        </DataTable>

        <DataTable v-if="state.services.length > 0" :data="state.services" :columns="serviceColumns" layout="own">
          <template #service-cell="{ row }">
            <span :class="CELL_TEXT" class="ps-4 font-mono text-sm text-highlighted">{{ row.original.service }}</span>
          </template>
          <template #tier-cell="{ row }">
            <span :class="[CELL_TEXT, row.original.tier === null ? 'text-muted' : 'text-highlighted']" class="text-sm tabular-nums">{{ row.original.tier === null ? "—" : figure(row.original.tier) }}</span>
          </template>
          <template #priority-cell="{ row }">
            <span :class="CELL_TEXT" class="text-sm tabular-nums text-highlighted">{{ row.original.priority === null ? "—" : figure(row.original.priority) }}</span>
          </template>
          <template #nodes-cell="{ row }">
            <span :class="CELL_TEXT" class="max-w-72 text-sm text-highlighted">{{ nodesText(row.original.nodes) }}</span>
          </template>
          <template #card-cell="{ row }">
            <span :class="CELL_TEXT" class="text-sm tabular-nums text-highlighted">{{ row.original.cardMiB === null ? "—" : mibText($t, row.original.cardMiB) }}</span>
          </template>
          <template #spread-cell="{ row }">
            <span :class="CELL_TEXT" class="text-sm text-highlighted">{{ spreadText(row.original) }}</span>
          </template>
        </DataTable>
      </section>

      <section class="flex flex-col gap-2">
        <h2 class="text-lg font-medium">{{ $t("arbiter.label.events") }}</h2>
        <ol class="flex flex-col gap-1 text-sm">
          <li v-for="(event, at) in state.events" :key="`${event.at}-${at}`" class="flex gap-3">
            <span class="shrink-0 text-muted tabular-nums">{{ clock(event.at) }}</span>
            <span v-if="event.node" class="shrink-0 font-medium">{{ labels.get(event.node) ?? event.node }}</span>
            <span class="min-w-0 wrap-anywhere">{{ event.text }}</span>
          </li>
        </ol>
      </section>
    </template>
  </div>
</template>

<script setup lang="ts">
import { useI18n } from "vue-i18n";
import { board, mibText, palette, sections, useCards } from "../domain/cards";
import { useNodeLabels } from "../domain/nodes";
import { countText } from "bmo-ui/app/domain/numbers";

import type { TableColumn } from "@nuxt/ui";
import type { CardsState } from "../domain/shapes";

const { t } = useI18n();

const CELL_TEXT = "flex h-full min-h-12 min-w-0 flex-col justify-center px-2 py-1";

const { state, failed, loading } = useCards();
const labels = useNodeLabels();
const shown = computed(() => (state.value ? board(state.value) : null));

// The clock the waits and the ages are counted against, ticking once a second while the screen is open.
const now = ref(Date.now() / 1000);
let ticking: ReturnType<typeof setInterval> | null = null;
onMounted(() => { ticking = setInterval(() => { now.value = Date.now() / 1000; }, 1_000); });
onBeforeUnmount(() => { if (ticking !== null) clearInterval(ticking); });

// The occupants lowest tier first, the order the rules yield in.
const tierRows = computed(() => [...(state.value?.tiers ?? [])].sort((one, other) => one.tier - other.tier));
const tierColumns = computed<TableColumn<CardsState["tiers"][number]>[]>(() => [
  { id: "occupant", header: t("arbiter.label.occupant"), meta: { class: { th: "w-full" } } },
  { id: "tier", header: t("arbiter.label.tier") },
  { id: "nodes", header: t("arbiter.label.nodes") }
]);
const serviceColumns = computed<TableColumn<CardsState["services"][number]>[]>(() => [
  { id: "service", header: t("arbiter.label.service"), meta: { class: { th: "w-full" } } },
  { id: "tier", header: t("arbiter.label.tier") },
  { id: "priority", header: t("arbiter.label.priority_value") },
  { id: "nodes", header: t("arbiter.label.nodes") },
  { id: "card", header: t("arbiter.label.card_memory") },
  { id: "spread", header: t("arbiter.label.spread") }
]);

function figure(value: number): string {
  return Number.isInteger(value) ? countText(value) : value.toLocaleString("ko-KR", { maximumFractionDigits: 2 });
}

function nodesText(names: readonly string[]): string {
  return names.length === 0 ? "—" : names.map((name) => labels.value.get(name) ?? name).join(" · ");
}

function spreadText(service: CardsState["services"][number]): string {
  return [t(service.many ? "arbiter.label.spread_many" : "arbiter.label.spread_one"), ...(service.alone ? [t("arbiter.label.card_alone")] : [])].join(" · ");
}

function clock(at: number): string {
  return new Date(at * 1000).toLocaleTimeString("ko-KR", { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false });
}
</script>
