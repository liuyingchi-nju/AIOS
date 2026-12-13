const form = document.querySelector("#taskForm");
const submitButton = document.querySelector("#submitButton");
const submitLabel = document.querySelector("#submitLabel");
const formMessage = document.querySelector("#formMessage");
const fileInput = document.querySelector("#paperFile");
const attachButton = document.querySelector("#attachButton");
const fileChip = document.querySelector("#fileChip");
const fileLabel = document.querySelector("#fileLabel");
const textToggle = document.querySelector("#textToggle");
const paperTextWrap = document.querySelector("#paperTextWrap");
const paperText = document.querySelector("#paperText");
const questionInput = document.querySelector("#question");
const messageScroll = document.querySelector("#messageScroll");
const messageList = document.querySelector("#messageList");
const taskEmpty = document.querySelector("#taskEmpty");
const taskDetail = document.querySelector("#taskDetail");
const taskStatus = document.querySelector("#taskStatus");
const taskMessage = document.querySelector("#taskMessage");
const resumeButton = document.querySelector("#resumeButton");
const progressValue = document.querySelector("#progressValue");
const stepItems = [...document.querySelectorAll("#stepList .step")];
const recentList = document.querySelector("#recentList");
const clearRecent = document.querySelector("#clearRecent");
const clearConversation = document.querySelector("#clearConversation");
const serverStatus = document.querySelector("#serverStatus");
const serverStatusText = document.querySelector("#serverStatusText");

const RECENT_KEY = "aios-paper-analysis-tasks";
let activeTask = null;
let activeMessage = null;
let pollTimer = null;
let taskStream = null;
let selectedFile = null;

function setFormMessage(message, type = "") {
  formMessage.textContent = message;
  formMessage.className = `form-message ${type}`.trim();
}

function setConnection(mode, message) {
  serverStatus.classList.remove("online", "offline");
  if (mode) serverStatus.classList.add(mode);
  serverStatusText.textContent = message;
}

function selectedMode() {
  return form.elements.mode.value;
}

function modeLabel(mode) {
  return mode === "deep" ? "深度分析" : "快速问答";
}

function appendInlineMarkdown(parent, text) {
  const tokenPattern =
    /(\*\*[^*]+\*\*|`[^`]+`|\*[^*]+\*|\[[^\]]+\]\(https?:\/\/[^)]+\))/g;
  let cursor = 0;
  for (const match of text.matchAll(tokenPattern)) {
    if (match.index > cursor) {
      parent.append(document.createTextNode(text.slice(cursor, match.index)));
    }
    const token = match[0];
    if (token.startsWith("**")) {
      const strong = document.createElement("strong");
      strong.textContent = token.slice(2, -2);
      parent.append(strong);
    } else if (token.startsWith("`")) {
      const code = document.createElement("code");
      code.textContent = token.slice(1, -1);
      parent.append(code);
    } else if (token.startsWith("*")) {
      const emphasis = document.createElement("em");
      emphasis.textContent = token.slice(1, -1);
      parent.append(emphasis);
    } else {
      const matchLink = token.match(/^\[([^\]]+)\]\((https?:\/\/[^)]+)\)$/);
      if (matchLink) {
        const link = document.createElement("a");
        link.textContent = matchLink[1];
        link.href = matchLink[2];
        link.target = "_blank";
        link.rel = "noreferrer noopener";
        parent.append(link);
      } else {
        parent.append(document.createTextNode(token));
      }
    }
    cursor = match.index + token.length;
  }
  if (cursor < text.length) {
    parent.append(document.createTextNode(text.slice(cursor)));
  }
}

function renderMarkdown(container, source) {
  container.replaceChildren();
  const lines = String(source || "").replace(/\r\n/g, "\n").split("\n");
  let index = 0;

  while (index < lines.length) {
    const line = lines[index];
    if (!line.trim()) {
      index += 1;
      continue;
    }

    if (line.trim().startsWith("```")) {
      const codeLines = [];
      index += 1;
      while (index < lines.length && !lines[index].trim().startsWith("```")) {
        codeLines.push(lines[index]);
        index += 1;
      }
      index += 1;
      const pre = document.createElement("pre");
      const code = document.createElement("code");
      code.textContent = codeLines.join("\n");
      pre.append(code);
      container.append(pre);
      continue;
    }

    const heading = line.match(/^(#{1,6})\s+(.+)$/);
    if (heading) {
      const element = document.createElement(`h${heading[1].length}`);
      appendInlineMarkdown(
        element,
        heading[2].replace(/\s+#+\s*$/, "").trim(),
      );
      container.append(element);
      index += 1;
      continue;
    }

    if (/^\s{0,3}([-*_])(?:\s*\1){2,}\s*$/.test(line)) {
      container.append(document.createElement("hr"));
      index += 1;
      continue;
    }

    if (line.includes("|") && index + 1 < lines.length) {
      const separator = lines[index + 1].trim();
      if (/^\|?[\s:|-]+\|?$/.test(separator) && separator.includes("-")) {
        const parseCells = (row) =>
          row
            .trim()
            .replace(/^\|/, "")
            .replace(/\|$/, "")
            .split("|")
            .map((cell) => cell.trim());
        const headers = parseCells(line);
        index += 2;
        const rows = [];
        while (index < lines.length && lines[index].includes("|") && lines[index].trim()) {
          rows.push(parseCells(lines[index]));
          index += 1;
        }
        const wrapper = document.createElement("div");
        wrapper.className = "markdown-table-wrap";
        const table = document.createElement("table");
        const thead = document.createElement("thead");
        const headRow = document.createElement("tr");
        headers.forEach((cell) => {
          const th = document.createElement("th");
          appendInlineMarkdown(th, cell);
          headRow.append(th);
        });
        thead.append(headRow);
        const tbody = document.createElement("tbody");
        rows.forEach((row) => {
          const tr = document.createElement("tr");
          headers.forEach((_, cellIndex) => {
            const td = document.createElement("td");
            appendInlineMarkdown(td, row[cellIndex] || "");
            tr.append(td);
          });
          tbody.append(tr);
        });
        table.append(thead, tbody);
        wrapper.append(table);
        container.append(wrapper);
        continue;
      }
    }

    if (/^\s*[-*]\s+/.test(line)) {
      const list = document.createElement("ul");
      while (index < lines.length && /^\s*[-*]\s+/.test(lines[index])) {
        const item = document.createElement("li");
        appendInlineMarkdown(item, lines[index].replace(/^\s*[-*]\s+/, ""));
        list.append(item);
        index += 1;
      }
      container.append(list);
      continue;
    }

    if (/^\s*\d+\.\s+/.test(line)) {
      const list = document.createElement("ol");
      while (index < lines.length && /^\s*\d+\.\s+/.test(lines[index])) {
        const item = document.createElement("li");
        appendInlineMarkdown(item, lines[index].replace(/^\s*\d+\.\s+/, ""));
        list.append(item);
        index += 1;
      }
      container.append(list);
      continue;
    }

    if (line.startsWith(">")) {
      const quote = document.createElement("blockquote");
      appendInlineMarkdown(quote, line.replace(/^>\s?/, ""));
      container.append(quote);
      index += 1;
      continue;
    }

    const paragraphLines = [line];
    index += 1;
    while (
      index < lines.length &&
      lines[index].trim() &&
      !/^(#{1,6}\s+|[-*]\s+|\d+\.\s+|>\s*|```|\s{0,3}([-*_])(?:\s*\1){2,}\s*$)/.test(lines[index].trim())
    ) {
      paragraphLines.push(lines[index]);
      index += 1;
    }
    const paragraph = document.createElement("p");
    appendInlineMarkdown(paragraph, paragraphLines.join("\n"));
    container.append(paragraph);
  }
}

function scrollMessages(force = true) {
  requestAnimationFrame(() => {
    const distanceFromBottom =
      messageScroll.scrollHeight -
      messageScroll.scrollTop -
      messageScroll.clientHeight;
    if (force || distanceFromBottom < 140) {
      messageScroll.scrollTop = messageScroll.scrollHeight;
    }
  });
}

function addMessage(role, text, options = {}) {
  const article = document.createElement("article");
  article.className = `message ${role === "user" ? "user-message" : "assistant-message"}`;

  const avatar = document.createElement("div");
  avatar.className = "message-avatar";
  avatar.setAttribute("aria-hidden", "true");
  avatar.textContent = role === "user" ? "你" : "P";

  const content = document.createElement("div");
  content.className = "message-content";

  const author = document.createElement("div");
  author.className = "message-author";
  author.textContent = role === "user" ? "你" : "论文分析助手";

  const bubble = document.createElement("div");
  bubble.className = "message-bubble";
  const body = document.createElement("div");
  body.className = "message-body";
  if (role === "user") {
    const paragraph = document.createElement("p");
    paragraph.textContent = text;
    body.append(paragraph);
  } else {
    renderMarkdown(body, text);
  }
  bubble.append(body);

  if (options.attachment) {
    bubble.append(
      createAttachment(options.attachment, options.fileUrl),
    );
  }

  if (options.status) {
    const status = document.createElement("div");
    status.className = "message-status";
    status.textContent = options.status;
    bubble.append(status);
  }

  content.append(author, bubble);
  article.append(avatar, content);
  messageList.append(article);
  scrollMessages();
  return article;
}

function createAttachment(filename, fileUrl) {
  const element = document.createElement(fileUrl ? "a" : "div");
  element.className = "message-attachment";
  element.textContent = `论文 · ${filename}`;
  if (fileUrl) {
    element.href = fileUrl;
    element.target = "_blank";
    element.rel = "noreferrer noopener";
    element.title = "在新标签页查看原始论文";
  }
  return element;
}

function updateMessageAttachment(article, filename, fileUrl) {
  if (!article || !fileUrl) return;
  const current = article.querySelector(".message-attachment");
  if (!current) return;
  current.replaceWith(createAttachment(filename, fileUrl));
}

function updateAssistantMessage(
  article,
  text,
  statusText = "",
  forceScroll = true,
) {
  if (!article) return;
  const body = article.querySelector(".message-body");
  const signature = `${text}\u0000${statusText}`;
  if (article.dataset.messageSignature === signature) return;
  renderMarkdown(body, text);
  let status = article.querySelector(".message-status");
  if (!status) {
    status = document.createElement("div");
    status.className = "message-status";
    article.querySelector(".message-bubble").append(status);
  }
  status.textContent = statusText;
  status.hidden = !statusText;
  article.dataset.messageSignature = signature;
  scrollMessages(forceScroll);
}

function readRecent() {
  try {
    const saved = JSON.parse(localStorage.getItem(RECENT_KEY) || "[]");
    return Array.isArray(saved) ? saved : [];
  } catch {
    return [];
  }
}

function writeRecent(tasks) {
  localStorage.setItem(RECENT_KEY, JSON.stringify(tasks.slice(0, 8)));
}

function saveTask(task) {
  const tasks = readRecent().filter((item) => item.id !== task.id);
  tasks.unshift(task);
  writeRecent(tasks);
  renderRecent();
}

function updateSavedTask(task) {
  const tasks = readRecent();
  const index = tasks.findIndex((item) => item.id === task.id);
  if (index >= 0) {
    tasks[index] = { ...tasks[index], ...task };
    writeRecent(tasks);
  } else {
    saveTask(task);
    return;
  }
  renderRecent();
}

function taskIdFrom(payload) {
  return String(
    payload.task_id ?? payload.taskId ?? payload.id ?? payload.execution_id ?? "",
  );
}

function taskStateFrom(payload) {
  const raw = String(payload.status || payload.state || "queued").toLowerCase();
  if (["completed", "done", "success", "succeeded"].includes(raw)) return "completed";
  if (raw === "interrupted") return raw;
  if (["failed", "error"].includes(raw)) return "failed";
  if (["running", "executing", "recovering", "resumed"].includes(raw)) return "running";
  return "queued";
}

function resultFrom(payload) {
  const value =
    payload.result ??
    payload.response?.response_message ??
    payload.response?.result ??
    payload.response ??
    payload.error ??
    "";
  return typeof value === "string" ? value : JSON.stringify(value, null, 2);
}

function partialResultFrom(task) {
  const sections = Array.isArray(task.partial_sections)
    ? task.partial_sections
    : [];
  return sections
    .map((section) => {
      const content = String(section.content || "").trimEnd();
      const placeholder =
        section.status === "running"
          ? "正在生成…"
          : section.status === "pending"
            ? "等待生成…"
            : "";
      if (!content && !placeholder) return "";
      return `## ${section.title || `步骤 ${section.index + 1}`}\n${content || placeholder}`;
    })
    .filter(Boolean)
    .join("\n\n");
}

function formatDate(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return value;
  return new Intl.DateTimeFormat("zh-CN", {
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(date);
}

function renderTask(task) {
  activeTask = task;
  const state = taskStateFrom(task);
  const progress = Math.max(
    state === "completed" || state === "failed" ? 100 : 5,
    Math.min(100, Number(task.progress ?? task.percent ?? 0)),
  );

  taskEmpty.hidden = true;
  taskDetail.hidden = false;
  progressValue.style.width = `${progress}%`;

  taskStatus.className = `status-badge ${state}`;
  taskStatus.textContent = {
    queued: "排队中",
    running: "执行中",
    completed: "已完成",
    failed: "执行失败",
    interrupted: "已中断",
  }[state];

  resumeButton.hidden = state !== "interrupted";

  const activeIndex = state === "queued" ? 0 : state === "completed" || state === "failed" ? 3 : 1;
  stepItems.forEach((step, index) => {
    step.classList.toggle("active", index <= activeIndex);
  });

  taskMessage.textContent =
    task.message ||
    task.current_step ||
    {
      queued: "任务正在等待可用资源。",
      running: "AIOS 正在执行模型与工具调用。",
      completed: "分析已完成。",
      failed: "任务执行失败。",
      interrupted: "任务已中断，可以从检查点继续。",
    }[state];

  if (activeMessage) {
    if (state === "completed") {
      updateAssistantMessage(activeMessage, resultFrom(task) || "分析已完成。", "");
    } else if (state === "interrupted") {
      updateAssistantMessage(activeMessage, taskMessage.textContent, "");
    } else if (state === "failed") {
      updateAssistantMessage(
        activeMessage,
        resultFrom(task) || "任务执行失败，请检查任务详情。",
        "",
      );
    } else {
      if ((task.mode || activeTask?.mode) === "deep") {
        updateAssistantMessage(activeMessage, "分析中...", "", false);
      } else {
        const partial = partialResultFrom(task);
        updateAssistantMessage(
          activeMessage,
          partial || "正在分析论文内容…",
          `${task.current_step || "执行中"} · ${progress}%`,
          false,
        );
      }
    }
  }
}

function renderRecent() {
  const tasks = readRecent();
  recentList.replaceChildren();
  if (!tasks.length) {
    const empty = document.createElement("p");
    empty.className = "empty-state";
    empty.textContent = "暂无任务记录。";
    recentList.append(empty);
    return;
  }

  tasks.forEach((task) => {
    const row = document.createElement("div");
    row.className = "recent-row";
    const button = document.createElement("button");
    button.className = "recent-item";
    button.type = "button";

    const dot = document.createElement("span");
    dot.className = `recent-dot ${taskStateFrom(task)}`;
    const copy = document.createElement("span");
    copy.className = "recent-copy";
    const title = document.createElement("strong");
    title.textContent = task.title || modeLabel(task.mode);
    const status = document.createElement("small");
    status.textContent = {
      queued: "排队中",
      running: "执行中",
      completed: "已完成",
      failed: "执行失败",
      interrupted: "已中断",
    }[taskStateFrom(task)] + ` · ${task.filename || "粘贴论文文本"}`;
    status.title = task.filename || "粘贴论文文本";
    copy.append(title, status);
    const time = document.createElement("span");
    time.className = "recent-time";
    time.textContent = formatDate(task.created_at);

    button.append(dot, copy, time);
    button.addEventListener("click", () => openTask(task));
    row.append(button);
    if (task.file_url && task.filename) {
      const fileLink = document.createElement("a");
      fileLink.className = "recent-file-link";
      fileLink.href = task.file_url;
      fileLink.target = "_blank";
      fileLink.rel = "noreferrer noopener";
      fileLink.textContent = `查看文件 · ${task.filename}`;
      fileLink.title = "在新标签页查看原始论文";
      row.append(fileLink);
    }
    recentList.append(row);
  });
}

function conversationChain(task) {
  const byId = new Map(readRecent().map((item) => [item.id, item]));
  const chain = [];
  const visited = new Set();
  let current = task;
  while (current && !visited.has(current.id)) {
    visited.add(current.id);
    chain.unshift(current);
    current = current.parent_id ? byId.get(current.parent_id) : null;
  }
  return chain;
}

function restoreTaskConversation(task) {
  clearTimeout(pollTimer);
  closeTaskStream();
  messageList.replaceChildren();
  activeMessage = null;

  conversationChain(task).forEach((item) => {
    const question = item.question || "继续分析这篇论文。";
    addMessage("user", question, {
      attachment: item.filename || "同一篇论文",
      fileUrl: item.file_url,
    });
    const state = taskStateFrom(item);
    const content =
      resultFrom(item) ||
      (state === "failed"
        ? "任务执行失败。"
        : state === "completed"
          ? "分析已经完成，但没有返回文本结果。"
          : "任务仍在执行中…");
    const article = addMessage("assistant", content, {
      status:
        state === "queued" || state === "running"
          ? `${item.current_step || "执行中"} · ${item.progress || 0}%`
          : "",
    });
    activeMessage = article;
  });

  activeTask = task;
  renderTask(task);
  scrollMessages();
}

async function openTask(task) {
  restoreTaskConversation(task);
  const state = taskStateFrom(task);
  if (state === "queued" || state === "running") {
    startTaskStream(task.id);
  } else {
    await pollTask(task.id);
  }
}

function setSelectedFile(file) {
  if (!file) {
    selectedFile = null;
    fileInput.value = "";
    fileChip.hidden = true;
    return;
  }
  if (file.size > 20 * 1024 * 1024) {
    setFormMessage("文件不能超过 20 MB。", "error");
    setSelectedFile(null);
    return;
  }
  selectedFile = file;
  fileLabel.textContent = file.name;
  fileChip.hidden = false;
  setFormMessage("");
}

function autoResizeQuestion() {
  questionInput.style.height = "auto";
  questionInput.style.height = `${Math.min(questionInput.scrollHeight, 220)}px`;
}

async function submitTask(event) {
  event?.preventDefault();
  if (submitButton.disabled) return;
  setFormMessage("");

  const question = questionInput.value.trim();
  const paperContent = paperText.value.trim();
  const parentId = activeTask?.id || null;
  const sourceName =
    selectedFile?.name ||
    (paperContent ? "粘贴论文文本" : parentId ? activeTask.filename || "同一篇论文" : "");

  if (!question) {
    setFormMessage("请输入希望分析的问题。", "error");
    questionInput.focus();
    return;
  }
  if (!paperContent && !selectedFile && !parentId) {
    setFormMessage("请添加论文文件或粘贴论文文本。", "error");
    return;
  }

  const mode = selectedMode();
  const data = new FormData();
  data.append("mode", mode);
  data.append("question", question);
  if (paperContent) data.append("paper_text", paperContent);
  if (selectedFile) data.append("file", selectedFile);
  if (parentId) data.append("parent_task_id", parentId);

  const userMessage = addMessage("user", question, { attachment: sourceName });
  activeMessage = addMessage("assistant", "正在提交论文分析任务…", {
    status: "等待任务编号",
  });

  submitButton.disabled = true;
  submitLabel.textContent = "提交中";
  questionInput.value = "";
  autoResizeQuestion();

  try {
    const response = await fetch("/api/tasks", { method: "POST", body: data });
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      throw new Error(body.detail || body.message || "任务提交失败。");
    }

    const payload = await response.json();
    const id = taskIdFrom(payload);
    if (!id) throw new Error("后端没有返回任务编号。");

    const task = {
      ...payload,
      id,
      mode,
      title: modeLabel(mode),
      status: payload.status || "queued",
      filename: sourceName,
      parent_id: payload.parent_id || parentId,
      question,
      created_at: payload.created_at || new Date().toISOString(),
    };
    saveTask(task);
    renderTask(task);
    updateMessageAttachment(userMessage, sourceName, payload.file_url);
    setFormMessage("任务已提交。", "success");
    setSelectedFile(null);
    paperText.value = "";
    paperTextWrap.hidden = true;
    startTaskStream(id);
  } catch (error) {
    updateAssistantMessage(activeMessage, error.message || "无法连接到分析服务。");
    setFormMessage(error.message || "无法连接到分析服务。", "error");
    setConnection("offline", "服务异常");
  } finally {
    submitButton.disabled = false;
    submitLabel.textContent = "发送";
  }
}

resumeButton.addEventListener("click", async () => {
  const id = activeTask?.id;
  if (!id) return;
  resumeButton.disabled = true;
  try {
    const response = await fetch(`/api/tasks/${encodeURIComponent(id)}/resume`, {
      method: "POST",
    });
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      throw new Error(body.detail || "无法恢复任务。");
    }
    if (activeTask?.id === id) startTaskStream(id);
  } catch (error) {
    if (activeTask?.id === id) taskMessage.textContent = error.message;
  } finally {
    resumeButton.disabled = false;
  }
});

async function pollTask(id) {
  clearTimeout(pollTimer);
  try {
    const response = await fetch(`/api/tasks/${encodeURIComponent(id)}`, {
      headers: { Accept: "application/json" },
    });
    if (!response.ok) {
      throw new Error(response.status === 404 ? "任务不存在。" : "无法读取任务状态。");
    }
    const payload = await response.json();
    if (activeTask?.id !== id) return;
    const task = { ...activeTask, ...payload, id };
    renderTask(task);
    updateSavedTask(task);
    const state = taskStateFrom(task);
    if (state === "queued" || state === "running") {
      pollTimer = setTimeout(() => pollTask(id), 1300);
    }
  } catch (error) {
    if (activeTask?.id !== id) return;
    taskMessage.textContent = error.message || "任务状态读取失败。";
    taskStatus.className = "status-badge failed";
    taskStatus.textContent = "连接异常";
  }
}

function closeTaskStream() {
  if (taskStream) {
    taskStream.close();
    taskStream = null;
  }
}

function startTaskStream(id) {
  closeTaskStream();
  clearTimeout(pollTimer);
  if (!window.EventSource) {
    pollTask(id);
    return;
  }

  const stream = new EventSource(
    `/api/tasks/${encodeURIComponent(id)}/events`,
  );
  taskStream = stream;

  stream.onmessage = (event) => {
    if (activeTask?.id !== id) {
      closeTaskStream();
      return;
    }
    try {
      const payload = JSON.parse(event.data);
      const task = { ...activeTask, ...payload, id };
      renderTask(task);
      updateSavedTask(task);
      const state = taskStateFrom(task);
      if (state === "completed" || state === "failed" || state === "interrupted") {
        closeTaskStream();
      }
    } catch {
      closeTaskStream();
      pollTask(id);
    }
  };

  stream.onerror = () => {
    closeTaskStream();
    if (
      activeTask?.id === id &&
      ["queued", "running"].includes(taskStateFrom(activeTask))
    ) {
      pollTask(id);
    }
  };
}

async function checkServer() {
  try {
    const response = await fetch("/status", {
      headers: { Accept: "application/json" },
      cache: "no-store",
    });
    if (!response.ok) throw new Error("offline");
    setConnection("online", "AIOS 已连接");
  } catch {
    setConnection("offline", "服务未连接");
  }
}

form.addEventListener("submit", submitTask);
attachButton.addEventListener("click", () => fileInput.click());
fileInput.addEventListener("change", () => setSelectedFile(fileInput.files[0]));
fileChip.addEventListener("click", () => setSelectedFile(null));

textToggle.addEventListener("click", () => {
  paperTextWrap.hidden = !paperTextWrap.hidden;
  if (!paperTextWrap.hidden) paperText.focus();
});

questionInput.addEventListener("input", autoResizeQuestion);
questionInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    form.requestSubmit();
  }
});

clearRecent.addEventListener("click", () => {
  localStorage.removeItem(RECENT_KEY);
  renderRecent();
});

clearConversation.addEventListener("click", () => {
  clearTimeout(pollTimer);
  closeTaskStream();
  activeTask = null;
  activeMessage = null;
  questionInput.value = "";
  paperText.value = "";
  paperTextWrap.hidden = true;
  setSelectedFile(null);
  setFormMessage("");
  messageList.replaceChildren();
  addMessage(
    "assistant",
    "开始新的对话。请添加论文并提出问题，我会在这里返回分析结果。",
  );
  taskEmpty.hidden = false;
  taskDetail.hidden = true;
  questionInput.focus();
});

renderRecent();
checkServer();
autoResizeQuestion();

const latestTask = readRecent()[0];
if (latestTask) {
  openTask(latestTask);
}
