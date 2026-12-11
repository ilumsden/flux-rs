
# VSCode Dev Containers

We have a [Dev Container](https://code.visualstudio.com/docs/remote/containers)
provided via the assets in [.devcontainer](https://code.visualstudio.com/docs/remote/containers#_create-a-devcontainerjson-file).

You can follow the [tutorial](https://code.visualstudio.com/docs/remote/containers-tutorial) where you'll basically
need to:

1. Install Docker, or compatible engine
2. Install the [Development Containers](vscode:extension/ms-vscode-remote.remote-containers) extension

Then you can go to the command palette (View -> Command Palette) and select `Dev Containers: Open Workspace in Container.`
The environment is based on the EL10 [`fluxrm/flux-core`](https://hub.docker.com/r/fluxrm/flux-core/tags) image.

In addition to the Flux runtime and development requirements, you get:

* bear
* fd
* gdb
* ripgrep
* Codex, Claude Code, and OpenCode CLIs

You are free to change the base image and rebuild if you need to test on another operating system!
When your container is built, when you open `Terminal -> New Terminal`, and you'll be in the container.
The dependencies for building flux-sched are installed. Try building - it will work without a hitch!

```bash
./autogen.sh
./configure --prefix=/usr/local
make
# This will install in the container to /usr/local
sudo make install
# This will test in the container
make check
```

Note that the above assumes installing libraries to `/usr/local`. If you install elsewhere, you'll need to adjust your
`LD_LIBRARY_PATH` or similar. IPython is provided in the container for Python development, along with other linting tools.
If you ever need to rebuild, you can either restart VSCode and open in the same way (and it will give you the option)
or you can do on demand in the command palette with `Dev Containers: Rebuild Container` (with or without cache).

[!NOTE]
> The container runs as the `fluxuser` account supplied by the base image.
> Its OpenCode, Codex, and Claude Code configuration directories are bind-mounted from
> `$HOME/.config/opencode`, `$HOME/.codex`, and `$HOME/.claude` on the host, respectively.

[!IMPORTANT]
> If you're behind a corporate proxy that intercepts TLS with a
> self-signed root CA, export that CA certificate (PEM or .crt format)
> into .devcontainer/certs/ before building the dev container. That
> directory is gitignored — nothing placed there is ever committed or
> pushed. If you're not behind such a proxy, you can ignore this
> entirely; the container builds and runs normally without it.
