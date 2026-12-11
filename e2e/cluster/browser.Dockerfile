# The cluster run's browser: headless Chromium, driven by Playwright.
#
# Microsoft's image carries the browsers and their system libraries and not
# the Python package, so it is added here at the same version rather than
# fetched by the pod on every run. Built by `make e2e-cluster` and handed to
# the cluster as the runtime image is; nothing pulls it from a registry.
FROM mcr.microsoft.com/playwright/python:v1.63.0-noble
RUN pip install --no-cache-dir --break-system-packages playwright==1.63.0
COPY browser.py /e2e/browser.py
# Each of these reaches the dashboard at its own address, from its pod.
COPY forwarder.py /e2e/forwarder.py
# Section T's: a terminal connecting, in the same image because it is the
# same browser.
COPY terminal.py /e2e/terminal.py
# Section P's: a person opening the plugin they launched.
COPY plugin.py /e2e/plugin.py
ENTRYPOINT ["python", "/e2e/browser.py"]
