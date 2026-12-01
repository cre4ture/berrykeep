import {
  getClusterRetirements,
  getNodeRetirementPreflight,
  HttpError,
  retireClusterNode,
  type NodeDescriptor,
  type NodeRetirementStatus
} from "@berrykeep/api";
import { Alert, Badge, Button, Card, Checkbox, Code, Group, Loader, Modal, Stack, Text, Textarea, TextInput } from "@mantine/core";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { formatUnixTs } from "../lib/format";

const historyKey = (token?: string) => ["cluster-retirements", token ?? ""];

// getRandomValues also works on the local HTTP admin interface, where randomUUID may be absent.
function requestId(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function errorMessage(error: unknown): string {
  if (error instanceof HttpError && error.payload && typeof error.payload === "object") {
    const payload = error.payload as Record<string, unknown>;
    if (typeof payload.error === "string") return payload.error;
    if (typeof payload.message === "string") return payload.message;
  }
  return error instanceof Error ? error.message : "The request could not be completed.";
}

export function HostRetirementControl({ node, localNodeId, localRetired, adminToken, onRetired }: {
  node: NodeDescriptor;
  localNodeId: string | undefined;
  localRetired: boolean;
  adminToken?: string;
  onRetired: () => Promise<unknown>;
}) {
  const queryClient = useQueryClient();
  const [opened, setOpened] = useState(false);
  const [reason, setReason] = useState("");
  const [confirmation, setConfirmation] = useState("");
  const [acknowledged, setAcknowledged] = useState(false);
  const [idempotencyKey, setIdempotencyKey] = useState(requestId);
  const preflight = useQuery({
    queryKey: ["host-retirement-preflight", node.node_id, adminToken ?? ""],
    queryFn: () => getNodeRetirementPreflight(node.node_id, adminToken),
    enabled: opened,
    retry: false
  });
  const removal = useMutation({
    mutationFn: () => retireClusterNode(node.node_id, {
      reason: reason.trim(), confirm_node_id: node.node_id, idempotency_key: idempotencyKey
    }, adminToken),
    onSuccess: async (status) => {
      queryClient.setQueryData<NodeRetirementStatus[]>(historyKey(adminToken), (existing = []) => [
        status, ...existing.filter((entry) => entry.retirement.retirement_id !== status.retirement.retirement_id)
      ]);
      setOpened(false);
      await Promise.all([
        queryClient.invalidateQueries({ queryKey: historyKey(adminToken) }),
        onRetired()
      ]);
    }
  });
  const disabled = localRetired || !localNodeId || node.node_id === localNodeId || node.status !== "offline";
  const canConfirm = preflight.data?.node.node_id === node.node_id
    && preflight.data.node.status === "offline" && !preflight.isFetching && !preflight.isError
    && (preflight.data.blockers?.length ?? 0) === 0
    && confirmation.trim() === node.node_id && reason.trim().length > 0 && acknowledged;

  function open() {
    setReason(""); setConfirmation(""); setAcknowledged(false);
    setIdempotencyKey(requestId()); removal.reset(); setOpened(true);
  }

  return <>
    <Button size="xs" variant="light" color="red" disabled={disabled} onClick={open}
      title={node.node_id === localNodeId ? "Use another node to remove this host" : "Permanently remove an offline host from the cluster"}>
      Remove host
    </Button>
    <Modal opened={opened} onClose={() => setOpened(false)} title="Permanently remove host" size="lg"
      closeOnClickOutside={!removal.isPending} closeOnEscape={!removal.isPending} withCloseButton={!removal.isPending}>
      <Stack gap="md">
        <Text>Remove <strong>{node.hostname ?? "this host"}</strong> from cluster distribution.</Text>
        <Code style={{ wordBreak: "break-all" }}>{node.node_id}</Code>
        <Alert color="red" title="Permanent removal">
          Connected peers apply this decision automatically. Disconnected peers apply it when they reconnect.
          This identity cannot rejoin; a replacement must enroll with a new node ID.
        </Alert>
        {preflight.isPending ? <Loader size="sm" aria-label="Checking host impact" /> : null}
        {preflight.isError ? <Alert color="red" title="Unable to check host impact">{errorMessage(preflight.error)}</Alert> : null}
        {preflight.data ? <Stack gap="xs">
          <Text size="sm">Last heartbeat: {formatUnixTs(preflight.data.node.last_heartbeat_unix)}</Text>
          <Text size="sm">Known replica references: {preflight.data.known_subjects}. References without another known online source: {preflight.data.subjects_without_another_online_source}.</Text>
          <Text size="xs" c="dimmed">References include current and historical file versions. Missing copies may be unavailable for recovery.</Text>
          {preflight.data.blockers?.length ? <Alert color="red" title="Upgrade required before removal">
            {preflight.data.blockers.map((warning) => <Text key={warning} size="sm">{warning}</Text>)}
          </Alert> : null}
          {preflight.data.compatibility_warnings?.length ? <Alert color="orange" title="Offline peer compatibility">
            {preflight.data.compatibility_warnings.map((warning) => <Text key={warning} size="sm">{warning}</Text>)}
          </Alert> : null}
          {preflight.data.policy_warnings.length > 0 ? <Alert color="orange" title="Replication policy needs attention">
            {preflight.data.policy_warnings.map((warning) => <Text key={warning} size="sm">{warning}</Text>)}
          </Alert> : null}
          {preflight.data.node.status !== "offline" ? <Alert color="orange">This host is currently online and cannot be removed.</Alert> : null}
        </Stack> : null}
        <Textarea label="Reason for removal" required value={reason} maxLength={512} autosize minRows={2}
          onChange={(event) => setReason(event.currentTarget.value)} disabled={removal.isPending} />
        <TextInput label="Confirm node ID" description="Enter the full node ID shown above." required value={confirmation}
          onChange={(event) => setConfirmation(event.currentTarget.value)} disabled={removal.isPending} />
        <Checkbox label="I understand that files with no surviving copy may be unavailable." checked={acknowledged}
          onChange={(event) => setAcknowledged(event.currentTarget.checked)} disabled={removal.isPending} />
        {removal.isError ? <Alert color="red" title="Host removal failed">{errorMessage(removal.error)}</Alert> : null}
        <Group justify="flex-end">
          <Button variant="default" onClick={() => setOpened(false)} disabled={removal.isPending}>Cancel</Button>
          <Button color="red" disabled={!canConfirm} loading={removal.isPending} onClick={() => removal.mutate()}>Permanently remove host</Button>
        </Group>
      </Stack>
    </Modal>
  </>;
}

export function HostRetirementHistory({ adminToken, enabled, localNodeId }: {
  adminToken?: string;
  enabled: boolean;
  localNodeId?: string;
}) {
  const [limit, setLimit] = useState(10);
  const history = useQuery({
    queryKey: historyKey(adminToken), queryFn: () => getClusterRetirements(adminToken),
    enabled, refetchInterval: 5000
  });
  if (!enabled || (!history.isError && !history.data?.length)) return null;
  const entries = [...(history.data ?? [])].sort((a, b) => b.retirement.created_at_unix - a.retirement.created_at_unix
    || a.retirement.retirement_id.localeCompare(b.retirement.retirement_id));
  const localRetired = entries.some((entry) => entry.retirement.target_node_id === localNodeId);
  return <Card withBorder radius="md" padding="lg">
    <Stack gap="md">
      <Text fw={700}>Removed hosts</Text>
      {localRetired ? <Alert color="red" title="This node has been removed">
        Cluster distribution is disabled on this node. Enroll it with a new node ID through a surviving node to join again.
      </Alert> : null}
      <Text size="sm" c="dimmed">Replica repair runs separately. Check the Repair page for its progress.</Text>
      {history.isError ? <Alert color="orange" title="Propagation status is unavailable">{errorMessage(history.error)}</Alert> : null}
      {entries.slice(0, limit).map((entry) => <Card withBorder key={entry.retirement.retirement_id} padding="sm">
        <Stack gap="xs">
          <Group justify="space-between">
            <Text fw={600}>{entry.retirement.hostname ?? "Removed host"}</Text>
            <Badge color={entry.pending_nodes.length > 0 ? "orange" : "green"}>
              {entry.pending_nodes.length > 0 ? `${entry.pending_nodes.length} peer${entry.pending_nodes.length === 1 ? "" : "s"} pending` : "All locally known peers acknowledged"}
            </Badge>
          </Group>
          <Code style={{ wordBreak: "break-all" }}>{entry.retirement.target_node_id}</Code>
          <Text size="sm">{entry.retirement.reason}</Text>
          <Text size="xs" c="dimmed">{formatUnixTs(entry.retirement.created_at_unix)} · {entry.retirement.actor}</Text>
          <Text size="sm">Applied on {entry.applied_nodes.length} known member{entry.applied_nodes.length === 1 ? "" : "s"}.</Text>
          {entry.pending_nodes.length > 0 ? <Text size="xs" c="dimmed" style={{ overflowWrap: "anywhere" }}>Waiting for: {entry.pending_nodes.join(", ")}</Text> : null}
          {entry.policy_warnings.map((warning) => <Text key={warning} size="sm" c="orange">{warning}</Text>)}
        </Stack>
      </Card>)}
      {entries.length > limit ? <Button variant="subtle" onClick={() => setLimit((value) => value + 10)}>Show older removals</Button> : null}
    </Stack>
  </Card>;
}
