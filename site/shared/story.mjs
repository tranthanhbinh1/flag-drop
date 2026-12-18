export const el = (id) => document.getElementById(id);

export async function load(file) {
  const response = await fetch("../extracts/" + file);
  if (!response.ok) throw Error(file);
  return response.json();
}

export function table(headers, rows) {
  return (
    "<table><thead><tr><th></th>" +
    headers.map((h) => "<th>" + h + "</th>").join("") +
    "</tr></thead><tbody>" +
    rows
      .map(
        ([name, ...cells]) =>
          '<tr><th scope="row">' + name + "</th>" + cells.map((c) => "<td>" + c + "</td>").join("") + "</tr>",
      )
      .join("") +
    "</tbody></table>"
  );
}

export function trackChapters() {
  const chapters = [...document.querySelectorAll(".chapters a")];
  let current;
  function update() {
    const atEnd = window.scrollY + window.innerHeight >= document.documentElement.scrollHeight - 1;
    const active = atEnd
      ? chapters.at(-1)
      : chapters.findLast((link) => document.querySelector(link.hash).getBoundingClientRect().top <= 100);
    if (active === current) return;
    current?.removeAttribute("aria-current");
    active?.setAttribute("aria-current", "location");
    current = active;
  }
  window.addEventListener("scroll", update, { passive: true });
  update();
  if (chapters.some((link) => link.hash === location.hash)) {
    document.querySelector(location.hash).scrollIntoView();
  }
}

export function showLoadError(error) {
  document.querySelector("article").hidden = true;
  el("status").textContent = "Couldn’t load the trip data or charts. Please reload, or return to Flag Drop.";
  console.error(error);
}
