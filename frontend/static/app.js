
const form = document.querySelector("#search-form");
const statusEl = document.querySelector("#status");
const resultsEl = document.querySelector("#results");
const submit = document.querySelector("#submit");

function escapeHtml(value) {
    return String(value ?? "").replace(/[&<>"']/g, c => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
    }[c]));
}

function safeImageUrl(value) {
    if (!value) return "";

    try {
        const url = new URL(value);

        if (!["http:", "https:"].includes(url.protocol)) {
            return "";
        }

        // Avoid mixed-content blocking when the website uses HTTPS.
        if (window.location.protocol === "https:" && url.protocol === "http:") {
            url.protocol = "https:";
        }

        return url.href;
    } catch {
        return "";
    }
}

function coverImage(url, title, size = "normal") {
    const imageUrl = safeImageUrl(url);

    if (!imageUrl) {
        return `
            <div class="cover-placeholder ${size}">
                <span>BOOK</span>
            </div>
        `;
    }

    return `
        <div class="cover-wrap ${size}">
            <img
                src="${escapeHtml(imageUrl)}"
                alt="Cover of ${escapeHtml(title)}"
                loading="lazy"
                onerror="this.style.display='none'; this.nextElementSibling.style.display='grid';"
            >
            <div class="cover-placeholder" style="display:none">
                <span>BOOK</span>
            </div>
        </div>
    `;
}

function renderBooks(container, rows) {
    if (!rows.length) {
        container.innerHTML =
            '<div class="empty">No matching books found.</div>';
        return;
    }

    container.innerHTML = rows.map(book => {
        const corr = Number(book.corr);
        const rating = Number(book.avg_rating);

        return `
            <article class="book-card">

                ${coverImage(book.image_url, book.book)}

                <div class="book-info">
                    <div class="book-title">
                        ${escapeHtml(book.book)}
                    </div>

                    <div class="book-rank">
                        RANK #${escapeHtml(book.rank)}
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
                            ${escapeHtml(book.n_raters)} readers
                        </div>
                    </div>
                </div>

            </article>
        `;
    }).join("");
}

form.addEventListener("submit", async event => {
    event.preventDefault();

    const params = new URLSearchParams({
        title: document.querySelector("#title").value.trim(),
        top_n: document.querySelector("#top_n").value,
        min_raters: document.querySelector("#min_raters").value,
        direction: document.querySelector("#direction").value
    });

    const author = document.querySelector("#author").value.trim();

    if (author) {
        params.set("author", author);
    }

    submit.disabled = true;
    statusEl.textContent = "Finding your next great read...";
    resultsEl.hidden = true;

    try {
        const response = await fetch(`/api/recommend?${params}`);

        const responseText = await response.text();

        let data;

        try {
            data = JSON.parse(responseText);
        } catch {
            throw new Error(
                `Invalid server response: ${responseText.slice(0, 300)}`
            );
        }

        if (!response.ok) {
            throw new Error(
                typeof data.detail === "string"
                    ? data.detail
                    : JSON.stringify(data.detail || data)
            );
        }

        // Selected target book
        const target = data.target;

        document.querySelector("#target").innerHTML = `
            <div class="target-cover">
                ${coverImage(
                    target.image_url,
                    target.title,
                    "large"
                )}
            </div>

            <div class="target-info">
                <div class="target-label">YOUR SELECTED BOOK</div>

                <h2>${escapeHtml(target.title)}</h2>

                <p>${escapeHtml(target.author)}</p>

                <div class="target-stats">
                    <span>📅 ${escapeHtml(target.year || "Unknown year")}</span>
                    <span>★ ${Number(target.avg_rating).toFixed(2)}</span>
                    <span>👥 ${escapeHtml(target.raters)} readers</span>
                </div>
            </div>
        `;

        // Separate results by direction
        const allResults = data.results || [];

        const topBooks = allResults.filter(
            book => book.direction === "top"
        );

        const worstBooks = allResults.filter(
            book => book.direction === "worst"
        );

        const direction = params.get("direction");

        renderBooks(
            document.querySelector("#top-list"),
            direction === "worst" ? [] : topBooks
        );

        renderBooks(
            document.querySelector("#worst-list"),
            direction === "top" ? [] : worstBooks
        );

        // Hide unused columns
        document.querySelector("#top-list").parentElement.style.display =
            direction === "worst" ? "none" : "";

        document.querySelector("#worst-list").parentElement.style.display =
            direction === "top" ? "none" : "";

        resultsEl.hidden = false;
        statusEl.textContent = "";

    } catch (error) {
        console.error("Recommendation error:", error);
        statusEl.textContent = error.message;

    } finally {
        submit.disabled = false;
    }
});
