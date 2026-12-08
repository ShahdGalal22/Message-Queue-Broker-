const $ = id => document.getElementById(id);

let topicsCreated = 0;
let messagesSent = 0;
let messagesReceived = 0;

let polling = false;
let pollingTimer = null;
let fetching = false;

const topics = new Map();

function log(message, type = "info") {
    const entry = document.createElement("div");
    entry.className = type;
    entry.textContent =
        `[${new Date().toLocaleTimeString()}] ${message}`;

    $("activityLog").appendChild(entry);
    $("activityLog").scrollTop =
        $("activityLog").scrollHeight;
}

function updateStats() {
    $("topicCount").textContent = topicsCreated;
    $("sentCount").textContent = messagesSent;
    $("receivedCount").textContent = messagesReceived;
}

async function checkStatus() {
    try {
        const response = await fetch("/api/status");
        const data = await response.json();

        $("brokerAddress").textContent = data.broker;

        $("brokerStatus").textContent =
            data.connected ? "Broker Online" : "Broker Offline";

        $("brokerStatus").className =
            data.connected ? "status online" : "status offline";

    } catch {
        $("brokerStatus").textContent = "Connection Failed";
        $("brokerStatus").className = "status offline";
    }
}

async function sendRequest(request) {
    const response = await fetch("/api/request", {
        method: "POST",
        headers: {
            "Content-Type": "application/json"
        },
        body: JSON.stringify(request)
    });

    const data = await response.json();

    if (!response.ok || data.status !== "success") {
        throw new Error(
            `${data.error_code || "ERROR"}: ${data.error || "Request failed"}`
        );
    }

    return data;
}

function renderPartitions(topic) {
    const container = $("partitions");
    container.replaceChildren();

    const partitions = topics.get(topic.toLowerCase());

    if (!partitions) {
        const empty = document.createElement("p");
        empty.textContent = "No session messages for this topic.";
        container.appendChild(empty);
        return;
    }

    partitions.forEach((messages, index) => {
        const card = document.createElement("div");
        card.className = "partition-card";

        const title = document.createElement("h3");
        title.textContent = `${topic} / Partition ${index}`;
        card.appendChild(title);

        const count = document.createElement("p");
        count.textContent = `${messages.length} session messages`;
        card.appendChild(count);

        messages.forEach(message => {
            const item = document.createElement("div");
            item.className = "message-card";

            const offset = document.createElement("small");
            offset.textContent = `Offset ${message.offset}`;

            const content = document.createElement("div");
            content.textContent = message.message;

            item.append(offset, content);
            card.appendChild(item);
        });

        container.appendChild(card);
    });
}

async function createTopic() {
    const topic = $("topicName").value.trim();
    const partitions = Number($("partitionCount").value);

    $("createBtn").disabled = true;

    try {
        const data = await sendRequest({
            type: "CREATE_TOPIC",
            topic,
            partitions
        });

        topics.set(
            data.topic.toLowerCase(),
            Array.from(
                { length: data.partitions },
                () => []
            )
        );

        topicsCreated++;

        $("producerTopic").value = data.topic;
        $("consumerTopic").value = data.topic;
        $("partition").value = 0;
        $("offset").value = 0;

        updateStats();
        renderPartitions(data.topic);

        log(
            `Topic "${data.topic}" created with ${data.partitions} partitions.`,
            "success"
        );

    } catch (error) {
        log(error.message, "error");
    } finally {
        $("createBtn").disabled = false;
    }
}

async function produceMessage() {
    const topic = $("producerTopic").value.trim();
    const message = $("message").value;

    $("produceBtn").disabled = true;

    try {
        const data = await sendRequest({
            type: "PRODUCE",
            topic,
            message
        });

        messagesSent++;

        const key = data.topic.toLowerCase();

        if (!topics.has(key)) {
            topics.set(key, []);
        }

        const partitions = topics.get(key);

        while (partitions.length <= data.partition) {
            partitions.push([]);
        }

        partitions[data.partition].push({
            offset: data.offset,
            message
        });

        updateStats();
        renderPartitions(data.topic);

        log(
            `ACK | Topic: ${data.topic} | Partition: ${data.partition} | Offset: ${data.offset}`,
            "success"
        );

        $("message").value = "";

    } catch (error) {
        log(error.message, "error");
    } finally {
        $("produceBtn").disabled = false;
    }
}

function appendMessage(topic, partition, message) {
    const row = document.createElement("tr");

    const values = [
        topic,
        partition,
        message.offset,
        message.message,
        message.timestamp
    ];

    values.forEach(value => {
        const cell = document.createElement("td");
        cell.textContent = value;
        row.appendChild(cell);
    });

    $("messageTable").appendChild(row);
}

async function fetchMessages(silent = false) {
    if (fetching) return false;

    fetching = true;

    const topic = $("consumerTopic").value.trim();
    const partition = Number($("partition").value);
    const offset = Number($("offset").value);
    const limit = Number($("limit").value);

    $("fetchBtn").disabled = true;
    $("replayBtn").disabled = true;

    try {
        const data = await sendRequest({
            type: "FETCH",
            topic,
            partition,
            offset,
            limit
        });

        data.messages.forEach(message => {
            appendMessage(data.topic, data.partition, message);
        });

        messagesReceived += data.messages.length;

        $("offset").value = data.next_offset;
        $("nextOffset").textContent =
            `Next Offset: ${data.next_offset}`;

        updateStats();

        if (data.messages.length > 0 || !silent) {
            log(
                `Fetched ${data.messages.length} messages | Partition: ${data.partition} | Next offset: ${data.next_offset}`,
                "success"
            );
        }

        return true;

    } catch (error) {
        log(error.message, "error");
        return false;

    } finally {
        fetching = false;
        $("fetchBtn").disabled = polling;
        $("replayBtn").disabled = polling;
    }
}

async function replayMessages() {
    if (fetching || polling) return;

    $("offset").value = 0;
    $("messageTable").replaceChildren();

    log("Replay started from offset 0.");

    await fetchMessages();
}

function stopPolling() {
    polling = false;

    clearTimeout(pollingTimer);

    $("followBtn").textContent = "Start Live Polling";

    ["consumerTopic", "partition", "offset", "limit",
     "fetchBtn", "replayBtn", "createBtn"].forEach(id => {
        $(id).disabled = false;
    });

    log("Live polling stopped.");
}

async function poll() {
    if (!polling) return;

    const success = await fetchMessages(true);

    if (!success) {
        stopPolling();
        return;
    }

    if (polling) {
        pollingTimer = setTimeout(poll, 1000);
    }
}

function togglePolling() {
    if (polling) {
        stopPolling();
        return;
    }

    if (fetching) return;

    polling = true;

    $("followBtn").textContent = "Stop Live Polling";

    ["consumerTopic", "partition", "offset", "limit",
     "fetchBtn", "replayBtn", "createBtn"].forEach(id => {
        $(id).disabled = true;
    });

    log("Live polling started.");

    poll();
}

$("createBtn").addEventListener("click", createTopic);
$("produceBtn").addEventListener("click", produceMessage);
$("fetchBtn").addEventListener("click", () => fetchMessages());
$("replayBtn").addEventListener("click", replayMessages);
$("followBtn").addEventListener("click", togglePolling);

$("clearBtn").addEventListener("click", () => {
    $("activityLog").replaceChildren();
});

checkStatus();
updateStats();

setInterval(checkStatus, 5000);
