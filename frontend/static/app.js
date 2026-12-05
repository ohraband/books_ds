
const form = document.querySelector("#search-form");
const statusEl = document.querySelector("#status");
const resultsEl = document.querySelector("#results");
const submit = document.querySelector("#submit");

const worksPanel = document.querySelector("#works-panel");
const popularPanel = document.querySelector("#popular-panel");
const errorPanel = document.querySelector("#error-panel");
const retryPanel = document.querySelector("#retry-panel");
const alternativesPanel = document.querySelector("#alternatives-panel");

const titleInput = document.querySelector("#title");
const authorInput = document.querySelector("#author");

let requestNumber = 0;
let suggestedTitle = "";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, character => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;"
  })[character]);
}

function safeImageUrl(value) {
  if (!value) return "";

  try {
    const url = new URL(value, window.location.origin);
    return ["http:", "https:"].includes(url.protocol) ? url.href : "";
  } catch {
    return "";
  }
}

function coverImage(url, title, size = "normal") {
  const src = safeImageUrl(url);

  if (!src) {
    return `<div class="cover-placeholder ${size}"><span>BOOK</span></div>`;
  }

  return `
    <div class="cover-wrap ${size}">
      <img
        src="${escapeHtml(src)}"
        alt="Cover of ${escapeHtml(title)}"
        loading="lazy"
        onerror="this.style.display='none';this.nextElementSibling.style.display='grid';"
      >
      <div class="cover-placeholder" style="display:none">
        <span>BOOK</span>
      </div>
    </div>
  `;
}

function setStatus(message, kind = "") {
  if (!statusEl) return;
  statusEl.textContent = message;
  statusEl.className = kind ? `status-${kind}` : "";
}

function hideMessages() {
  errorPanel.hidden = true;
  retryPanel.hidden = true;
  alternativesPanel.hidden = true;
  suggestedTitle = "";
}

function showError(message) {
  errorPanel.hidden = false;
  document.querySelector("#error-message").textContent = message;
}

// FastAPI may return either:
// { "detail": { "message": "...", "alternatives": [...] } }
// or a directly returned object containing message and alternatives.
function unwrapDetail(data) {
  let detail = data?.detail ?? data;

  // Handle an additional wrapper if one is present.
  if (
    detail &&
    typeof detail === "object" &&
    detail.detail &&
    typeof detail.detail === "object"
  ) {
    detail = detail.detail;
  }

  return detail;
}

function messageFor(status, detail) {
  const message =
    typeof detail === "string"
      ? detail
      : detail?.message || "";

  if (status === 404) {
    return "No matching book was found. Try another title or author.";
  }

  if (status === 422) {
    return message || "There aren't enough comparable ratings for this book.";
  }

  if (status === 502) {
    return `Could not reach the recommender. ${message}`;
  }

  if (status === 503) {
    return "The recommendation cache is warming up. Please try again shortly.";
  }

  return message || `The request failed (${status}).`;
}

// ---------------------------------------------------------------------------
// API requests
// ---------------------------------------------------------------------------

async function requestJson(url, timeoutMs = 90000) {
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), timeoutMs);

  let response;

  try {
    response = await fetch(url, {
      signal: controller.signal,
      headers: { "Accept": "application/json" }
    });
  } catch (error) {
    if (error.name === "AbortError") {
      throw new Error("The API request timed out. Please try again.");
    }

    throw new Error(
      "Could not connect to the local web app. Check that the server is running."
    );
  } finally {
    clearTimeout(timeout);
  }

  const raw = await response.text();
  let data;

  try {
    data = raw ? JSON.parse(raw) : {};
  } catch {
    throw new Error(`Invalid server response: ${raw.slice(0, 250)}`);
  }

  if (!response.ok) {
    const detail = unwrapDetail(data);
    const error = new Error(messageFor(response.status, detail));

    error.status = response.status;
    error.detail = detail;

    throw error;
  }

  return data;
}

// ---------------------------------------------------------------------------
// Recommendation result cards
// ---------------------------------------------------------------------------

function renderBooks(container, rows) {
  if (!Array.isArray(rows) || !rows.length) {
    container.innerHTML = `<div class="empty">No matching books found.</div>`;
    return;
  }

  container.innerHTML = rows.map(book => {
    const bookTitle = book.book || book.title || "Untitled";
    const corr = Number(book.corr);
    const rating = Number(book.avg_rating);

    return `
      <article class="book-card">
        ${coverImage(book.image_url, bookTitle)}

        <div class="book-info">
          <div class="book-title">${escapeHtml(bookTitle)}</div>

          <div class="book-rank">
            RANK #${escapeHtml(book.rank ?? "—")}
          </div>

          <div class="book-stats">
            <div class="correlation">
              ${Number.isFinite(corr) ? corr.toFixed(3) : "—"}
              <span>correlation</span>
            </div>

            <div class="rating">
              ★ ${Number.isFinite(rating) ? rating.toFixed(2) : "—"}
            </div>

            <div class="raters">
              ${escapeHtml(book.n_raters ?? "—")} rating rows
            </div>
          </div>
        </div>
      </article>
    `;
  }).join("");
}

// ---------------------------------------------------------------------------
// Alternative and candidate works
// ---------------------------------------------------------------------------

function renderChoices(container, rows, label = "Use this book") {
  if (!Array.isArray(rows) || !rows.length) {
    container.innerHTML = `<div class="empty">No alternatives were provided.</div>`;
    return;
  }

  container.innerHTML = rows.map((work, index) => {
    const title = work.title || work.book || "Untitled";

    return `
      <article class="choice-card">
        ${coverImage(work.image_url, title)}

        <div class="choice-info">
          <div class="book-title">${escapeHtml(title)}</div>
          <div class="book-author">
            ${escapeHtml(work.author || "Unknown author")}
          </div>

          ${
            work.raters != null
              ? `<div class="choice-meta">${escapeHtml(work.raters)} raters</div>`
              : ""
          }
        </div>

        <button
          type="button"
          class="choice-button"
          data-choice="${index}"
        >
          ${escapeHtml(label)}
        </button>
      </article>
    `;
  }).join("");

  container.querySelectorAll("[data-choice]").forEach(button => {
    button.addEventListener("click", () => {
      const work = rows[Number(button.dataset.choice)];
      const title = work.title || work.book || "";
      const author = work.author || "";

      titleInput.value = title;
      authorInput.value = author;

      runRecommendation(title, author);
    });
  });
}

// ---------------------------------------------------------------------------
// Target book
// ---------------------------------------------------------------------------

function renderTarget(target) {
  const rating = Number(target.avg_rating);

  document.querySelector("#target").innerHTML = `
    <div class="target-cover">
      ${coverImage(target.image_url, target.title, "large")}
    </div>

    <div class="target-info">
      <div class="target-label">YOUR SELECTED BOOK</div>
      <h2>${escapeHtml(target.title || "Selected book")}</h2>
      <p>${escapeHtml(target.author || "Unknown author")}</p>

      <div class="target-stats">
        <span>📅 ${escapeHtml(target.year || "Unknown year")}</span>
        <span>★ ${Number.isFinite(rating) ? rating.toFixed(2) : "—"}</span>
        <span>👥 ${escapeHtml(target.raters ?? "—")} raters</span>
      </div>
    </div>
  `;
}

// ---------------------------------------------------------------------------
// Candidate works lookup (404 handling)
// ---------------------------------------------------------------------------

async function showWorks(title, author) {
  const params = new URLSearchParams({
    title,
    limit: "10"
  });

  if (author) params.set("author", author);

  try {
    const data = await requestJson(`/api/works?${params}`);

    const rows = Array.isArray(data)
      ? data
      : (data.works || data.results || data.candidates || []);

    worksPanel.hidden = false;

    renderChoices(
      document.querySelector("#works-list"),
      rows,
      "Choose"
    );
  } catch (error) {
    worksPanel.hidden = false;
    document.querySelector("#works-list").innerHTML =
      `<div class="empty">${escapeHtml(error.message)}</div>`;
  }
}

// ---------------------------------------------------------------------------
// Structured 422 response
// ---------------------------------------------------------------------------

function showSparseUniverse(detail) {
  const alternatives = Array.isArray(detail?.alternatives)
    ? detail.alternatives
    : [];

  const message = detail?.message ||
    "There aren't enough comparable ratings for this book.";

  retryPanel.hidden = false;
  document.querySelector("#retry-message").textContent = message;

  suggestedTitle = detail?.try || "";

  const retryButton = document.querySelector("#retry-button");

  if (suggestedTitle) {
    retryButton.hidden = false;
    retryButton.textContent = `Try "${suggestedTitle}" →`;
  } else {
    retryButton.hidden = true;
  }

  if (alternatives.length) {
    alternativesPanel.hidden = false;

    renderChoices(
      document.querySelector("#alternatives-list"),
      alternatives,
      "Try this title"
    );
  } else {
    alternativesPanel.hidden = true;
  }
}

// ---------------------------------------------------------------------------
// Main recommendation request
// ---------------------------------------------------------------------------

async function runRecommendation(overrideTitle, overrideAuthor) {
  const title = (overrideTitle ?? titleInput.value).trim();
  const author = (overrideAuthor ?? authorInput.value).trim();

  if (!title) {
    setStatus("Enter a book title first.", "error");
    titleInput.focus();
    return;
  }

  const currentRequest = ++requestNumber;

  const params = new URLSearchParams({
    title,
    top_n: document.querySelector("#top_n").value,
    min_raters: document.querySelector("#min_raters").value,
    direction: document.querySelector("#direction").value
  });

  if (author) params.set("author", author);

  submit.disabled = true;

  hideMessages();
  worksPanel.hidden = true;
  popularPanel.hidden = true;
  resultsEl.hidden = true;

  setStatus("Finding your next great read…");

  try {
    const data = await requestJson(`/api/recommend?${params}`);

    if (currentRequest !== requestNumber) return;

    if (!data.target || !Array.isArray(data.results)) {
      throw new Error(
        "Unexpected recommender response: expected target and results."
      );
    }

    renderTarget(data.target);

    const direction = params.get("direction");

    const top = data.results.filter(book => book.direction === "top");
    const worst = data.results.filter(book => book.direction === "worst");

    // If the API doesn't include per-row direction, don't silently discard
    // all results. Display them in the first results section.
    const hasDirections = data.results.some(book =>
      book.direction === "top" || book.direction === "worst"
    );

    renderBooks(
      document.querySelector("#top-list"),
      hasDirections ? top : data.results
    );

    renderBooks(
      document.querySelector("#worst-list"),
      worst
    );

    document.querySelector("#top-section").hidden =
      direction === "worst";

    document.querySelector("#worst-section").hidden =
      direction === "top" || !hasDirections;

    // more_popular is optional and appears on successful responses.
    const popular = Array.isArray(data.more_popular)
      ? data.more_popular
      : [];

    if (popular.length) {
      popularPanel.hidden = false;

      renderChoices(
        document.querySelector("#popular-list"),
        popular,
        "Try this title"
      );
    }

    resultsEl.hidden = false;
    setStatus("Recommendations loaded.", "success");

  } catch (error) {
    console.error("Recommendation error:", error);

    if (currentRequest !== requestNumber) return;

    setStatus(error.message, "error");

    if (error.status === 422) {
      const detail = error.detail;

      if (
        detail &&
        typeof detail === "object" &&
        (detail.alternatives || detail.try || detail.message)
      ) {
        showSparseUniverse(detail);
      } else {
        showError(error.message);
      }

    } else if (error.status === 404) {
      await showWorks(title, author);

    } else {
      showError(error.message);
    }

  } finally {
    if (currentRequest === requestNumber) {
      submit.disabled = false;
    }
  }
}

// ---------------------------------------------------------------------------
// Event listeners
// ---------------------------------------------------------------------------

form.addEventListener("submit", event => {
  event.preventDefault();
  runRecommendation();
});

document.querySelector("#close-works").addEventListener("click", () => {
  worksPanel.hidden = true;
});

document.querySelector("#retry-button").addEventListener("click", () => {
  if (!suggestedTitle) return;

  titleInput.value = suggestedTitle;
  authorInput.value = "";

  runRecommendation(suggestedTitle, "");
});

// ---------------------------------------------------------------------------
// API health check
// ---------------------------------------------------------------------------

async function checkHealth() {
  const element = document.querySelector("#health-status");

  if (!element) return;

  element.textContent = "Checking API…";
  element.className = "health-status";

  try {
    // Don't let a slow health endpoint leave the page stuck indefinitely.
    const data = await requestJson("/api/health", 8000);

    if (data.ok) {
      element.textContent = "API connected";
      element.className = "health-status healthy";
    } else if (data.configured) {
      element.textContent = "API unavailable";
      element.className = "health-status unhealthy";
    } else {
      element.textContent = "API not configured";
      element.className = "health-status unhealthy";
    }

  } catch (error) {
    console.error("Health check failed:", error);

    element.textContent =
      error.message.includes("timed out")
        ? "API check timed out"
        : "API status unavailable";

    element.className = "health-status unhealthy";
  }
}

// Start health check after the page loads.
checkHealth();
