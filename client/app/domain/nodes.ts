import { relayCall } from "bmo-ui/app/domain/relay";

// The names a person reads for the nodes, from the node service the console relays; where it does not answer, a
// node reads by its own name.

export function useNodeLabels(): ComputedRef<Map<string, string>> {
  const labels = shallowRef(new Map<string, string>());

  onMounted(async () => {
    try {
      const nodes = await relayCall<{ name: string; label: string }[]>("node", "/nodes");
      labels.value = new Map(nodes.map((node) => [node.name, node.label]));
    } catch {
      // The board stands on the master's names.
    }
  });

  return computed(() => labels.value);
}
