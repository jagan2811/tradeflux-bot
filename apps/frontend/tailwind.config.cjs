// Tailwind is compiled into a file the dashboard serves itself (it used to be
// cdn.tailwindcss.com in the browser, which left the page unstyled whenever
// that address didn't resolve). Version pinned to the CDN's last: 3.4.17.
//
// After changing classes in react-dashboard-light.html, refresh the copy used
// when running without Docker (the Docker build compiles its own):
//
//   docker run --rm -v D:/trading_bot_v3/apps/frontend:/src -w /src node:22-alpine \
//     npx -y tailwindcss@3.4.17 -c tailwind.config.cjs -i tailwind.input.css -o assets/tailwind.css --minify
module.exports = {
    darkMode: 'class',
    content: ['./react-dashboard-light.html'],
    // Bot badge colours come from the database / API, so they never appear in
    // the page's source for the compiler to find.
    safelist: [{
        pattern: /^bg-(slate|gray|zinc|red|orange|amber|yellow|lime|green|emerald|teal|cyan|sky|blue|indigo|violet|purple|fuchsia|pink|rose)-(400|500|600|700|800|900)$/,
    }],
    theme: {
        extend: {
            colors: {
                zinc: { 850: '#202024', 900: '#18181b', 950: '#09090b' },
                brand: { green: '#10b981', blue: '#3b82f6', purple: '#6366f1', orange: '#f97316' },
            },
        },
    },
};
