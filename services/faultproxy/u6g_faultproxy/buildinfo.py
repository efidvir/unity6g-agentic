"""The record of the lab's TeraFlowSDN build: the ConfigMap tfs-build-info of the namespace u6g-lab, mounted
as a directory with one file per key.

    tag                     the image tag, u6g-<first 7 characters of the deploy files' commit>
    deploy-files-revision   the full commit of the fork's deploy files
    components              the deployed components, separated by spaces
    deployed-at             the deployment's time
    images                  one line per image: <reference> <image ID> <revision> <source>, the revision
                            and the source from the image's labels org.opencontainers.image.revision and
                            .source

The deploy scripts rewrite the record at each deployment, so the proxy reads it again for every answer of its
version path."""

from dataclasses import dataclass
from pathlib import Path

KEYS = ("tag", "deploy-files-revision", "components", "deployed-at", "images")


class BuildInfoError(ValueError):
    """The record cannot be read; the message names the key."""


@dataclass(frozen=True)
class Image:
    reference: str
    image_id: str
    revision: str
    source: str

    @property
    def component(self) -> str:
        """The component the image is of: the last part of its repository, without the tag or digest."""
        repository = self.reference.split("@", 1)[0]
        name = repository.rsplit("/", 1)[-1]
        return name.split(":", 1)[0]


@dataclass(frozen=True)
class BuildInfo:
    tag: str
    deploy_files_revision: str
    components: tuple[str, ...]
    deployed_at: str
    images: tuple[Image, ...]

    def image(self, component: str) -> Image:
        found = [image for image in self.images if image.component == component]
        if len(found) != 1:
            raise BuildInfoError(
                f"images holds {len(found)} images of the component {component}, one expected"
            )
        return found[0]

    def to_json(self, component: str) -> dict[str, str]:
        image = self.image(component)
        return {
            "component": component,
            "revision": image.revision,
            "image": image.reference,
            "imageId": image.image_id,
            "source": image.source,
            "tag": self.tag,
            "deployFilesRevision": self.deploy_files_revision,
            "deployedAt": self.deployed_at,
        }


def read_build_info(directory: Path) -> BuildInfo:
    """The record from its mounted directory; BuildInfoError where a key is missing or malformed."""
    values = {}
    for key in KEYS:
        path = directory / key
        try:
            text = path.read_text(encoding="utf-8").strip()
        except OSError as err:
            raise BuildInfoError(f"{key}: {err.strerror or err}") from err
        if not text:
            raise BuildInfoError(f"{key} is empty")
        values[key] = text
    images = []
    for number, line in enumerate(values["images"].splitlines(), start=1):
        parts = line.split()
        if not parts:
            continue
        if len(parts) != 4:
            raise BuildInfoError(
                f"images line {number} holds {len(parts)} fields: reference, ID, revision, source"
            )
        images.append(Image(*parts))
    return BuildInfo(
        tag=values["tag"],
        deploy_files_revision=values["deploy-files-revision"],
        components=tuple(values["components"].split()),
        deployed_at=values["deployed-at"],
        images=tuple(images),
    )


__all__ = ["KEYS", "BuildInfo", "BuildInfoError", "Image", "read_build_info"]
