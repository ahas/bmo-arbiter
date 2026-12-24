import { relayCall } from "bmo-ui/app/domain/relay";

// The names a person reads for the nodes, from the node service the console relays; where it does not answer, a
// node reads by its own name.

interface NodePage {
  items: { name: string; label: string }[];
  more: boolean;
}

async function readLabels(): Promise<Map<string, string>> {
  const labels = new Map<string, string>();
  let after: string | undefined;

  for (;;) {
    const page = await relayCall<NodePage>("node", "/nodes", after === undefined ? {} : { query: { after } });

    for (const node of page.items) labels.set(node.name, node.label);

    after = page.items.at(-1)?.name;

    if (!page.more || after === undefined) return labels;
  }
}

export function useNodeLabels(): ComputedRef<Map<string, string>> {
  const labels = shallowRef(new Map<string, string>());

  onMounted(async () => {
    try {
      labels.value = await readLabels();
    } catch {
      // The board stands on the master's names.
    }
  });

  return computed(() => labels.value);
}
