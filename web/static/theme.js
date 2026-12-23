// Loaded before the page paints, so the chosen theme never flashes.
document.documentElement.dataset.theme = localStorage.getItem("theme") || "dark";
