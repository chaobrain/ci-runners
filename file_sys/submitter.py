"""Forward dataset and experiment requests to an existing file service."""


class File_Submitter:
    """The caller supplies an authenticated actor and the shared file service."""

    def __init__(self, file_service):
        self.file_service = file_service

    def Dataset_Submit(self, actor, source, dataset, version, *, release=False,
                       published_at=None, notes=""):
        return self.file_service.Dataset_Submit(
            actor, source, dataset, version, release=release,
            published_at=published_at, notes=notes,
        )

    def Experiment_Submit(self, actor, source, project, experiment_id, run_id):
        return self.file_service.Experiment_Submit(
            actor, source, project, experiment_id, run_id,
        )

    def Data_Delete(self, actor, path):
        """Delete a managed data directory, not a workspace or fixed root."""
        target = self.file_service.state.Path_Data(path)
        return self.file_service.Directory_Delete(actor, target)
